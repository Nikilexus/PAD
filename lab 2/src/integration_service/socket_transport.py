from __future__ import annotations

import select
import socket
import threading
import time
from dataclasses import dataclass
from socketserver import BaseRequestHandler, ThreadingTCPServer
from typing import Any, Literal

from src.integration_service.broker import Broker, ConsumerDisconnectedError
from src.integration_service.message import Message
from src.integration_service.protocol import (
    ProtocolError,
    decode_json_frame,
    encode_json_frame,
    message_from_dict,
    message_to_dict,
)


@dataclass(frozen=True)
class TransportAddress:
    host: str
    port: int


TransportMode = Literal["tcp", "udp"]


class RemoteSocketConsumer:
    def __init__(self, name: str, connection: socket.socket, timeout: float = 1.0) -> None:
        self.name = name
        self._connection = connection
        self._lock = threading.Lock()
        self._connection.settimeout(timeout)
        self._timeout = timeout
        self._closed = threading.Event()

    def handle(self, message: Message) -> None:
        with self._lock:
            try:
                self._connection.sendall(
                    encode_json_frame({"action": "deliver", "message": message_to_dict(message)})
                )
                response = _read_json_frame(self._connection, timeout=self._timeout)
            except (OSError, ProtocolError) as exc:
                self.close()
                raise ConsumerDisconnectedError(f"TCP receiver disconnected or ACK timed out: {exc}") from exc

        if response.get("action") != "ack":
            reason = response.get("reason", "remote consumer returned NACK")
            raise RuntimeError(str(reason))

    def close(self) -> None:
        self._closed.set()
        try:
            self._connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass

    def wait_disconnected(self) -> None:
        # Only peek while no worker is reading an ACK on this connection.
        while not self._closed.wait(0.05):
            if not self._lock.acquire(blocking=False):
                continue
            try:
                readable, _, _ = select.select([self._connection], [], [], 0)
                if readable and not self._connection.recv(1, socket.MSG_PEEK):
                    self.close()
            except OSError:
                self.close()
            finally:
                self._lock.release()


class SocketBrokerServer:
    def __init__(self, broker: Broker | None = None, host: str = "127.0.0.1", port: int = 0,
                 ack_timeout: float = 1.0) -> None:
        if ack_timeout <= 0:
            raise ValueError("ACK timeout must be positive")
        self.broker = broker or Broker(storage_path="data/tcp-broker.sqlite3")
        self.ack_timeout = ack_timeout
        self._consumers: set[RemoteSocketConsumer] = set()
        self._consumer_lock = threading.Lock()
        self._server = _BrokerTCPServer((host, port), _BrokerRequestHandler)
        self._server.owner = self
        self._thread: threading.Thread | None = None

    @property
    def address(self) -> TransportAddress:
        host, port = self._server.server_address
        return TransportAddress(host=host, port=port)

    def start(self) -> None:
        self.broker.start_workers()
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._server.shutdown()
        with self._consumer_lock:
            for consumer in self._consumers:
                consumer.close()
        self.broker.stop_workers()
        self._server.server_close()
        if self._thread is not None:
            self._thread.join(timeout=2)

    def register_consumer(self, event_type: str, consumer: RemoteSocketConsumer) -> None:
        self.broker.subscribe(event_type, consumer)

    def publish(self, message: Message) -> Message:
        return self.broker.publish(message)


class UdpRemoteConsumer:
    def __init__(self, name: str, address: tuple[str, int], timeout: float = 0.3) -> None:
        self.name = name
        self.address = address
        self.timeout = timeout
        self.ready = threading.Event()
        self.ready.set()

    def handle(self, message: Message) -> None:
        self.ready.wait()
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as delivery_socket:
            delivery_socket.settimeout(self.timeout)
            delivery_socket.sendto(
                encode_json_frame({"action": "deliver", "message": message_to_dict(message)}),
                self.address,
            )
            try:
                response, _ = delivery_socket.recvfrom(65535)
            except socket.timeout as exc:
                raise ConsumerDisconnectedError("remote UDP consumer did not ACK before timeout") from exc
            except OSError as exc:
                raise ConsumerDisconnectedError("remote UDP consumer disconnected") from exc

        data = decode_json_frame(response)
        if data.get("action") != "ack":
            reason = data.get("reason", "remote UDP consumer returned NACK")
            raise RuntimeError(str(reason))


class UdpBrokerServer:
    def __init__(self, broker: Broker | None = None, host: str = "127.0.0.1", port: int = 0) -> None:
        self.broker = broker or Broker(storage_path="data/udp-broker.sqlite3")
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._socket.bind((host, port))
        self._socket.settimeout(0.2)
        self._running = threading.Event()
        self._thread: threading.Thread | None = None

    @property
    def address(self) -> TransportAddress:
        host, port = self._socket.getsockname()
        return TransportAddress(host=host, port=port)

    def start(self) -> None:
        self.broker.start_workers()
        self._running.set()
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._running.clear()
        if self._thread is not None:
            self._thread.join(timeout=2)
        self._socket.close()
        self.broker.stop_workers()

    def _serve(self) -> None:
        while self._running.is_set():
            try:
                frame, client_address = self._socket.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                return

            threading.Thread(
                target=self._handle_request,
                args=(frame, client_address),
                daemon=True,
            ).start()

    def _handle_request(self, frame: bytes, client_address: tuple[str, int]) -> None:
        try:
            request = decode_json_frame(frame)
            action = request.get("action")
            if action == "subscribe":
                self._subscribe(request, client_address)
            elif action == "unsubscribe":
                event_type = str(request.get("event_type", ""))
                name = str(request.get("consumer", ""))
                for consumer in self.broker.subscribers_for(event_type):
                    if consumer.name == name and consumer.address == client_address:
                        self.broker.unsubscribe(event_type, consumer)
                self._socket.sendto(encode_json_frame({"status": "unsubscribed"}), client_address)
            elif action == "publish":
                self._publish(request, client_address)
            else:
                self._send_error(client_address, "unknown action")
        except ProtocolError as exc:
            self._send_error(client_address, str(exc))

    def _subscribe(self, request: dict[str, Any], client_address: tuple[str, int]) -> None:
        event_type = str(request.get("event_type", ""))
        consumer_name = str(request.get("consumer", ""))
        if not event_type or not consumer_name:
            raise ProtocolError("subscription requires event_type and consumer")

        consumer = UdpRemoteConsumer(consumer_name, client_address)
        consumer.ready.clear()
        try:
            self.broker.subscribe(event_type, consumer)
            self._socket.sendto(encode_json_frame({"status": "subscribed"}), client_address)
        finally:
            consumer.ready.set()

    def _publish(self, request: dict[str, Any], client_address: tuple[str, int]) -> None:
        if "message" not in request:
            raise ProtocolError("publish requires message")

        published = self.broker.publish(message_from_dict(request["message"]))
        self._socket.sendto(
            encode_json_frame({"status": "published", "message": message_to_dict(published)}),
            client_address,
        )

    def _send_error(self, client_address: tuple[str, int], message: str) -> None:
        self._socket.sendto(encode_json_frame({"status": "error", "error": message}), client_address)


class SocketSender:
    def __init__(self, address: TransportAddress) -> None:
        self.address = address

    def publish(self, message: Message) -> Message:
        response = _request(
            self.address,
            {"action": "publish", "message": message_to_dict(message)},
        )
        if response.get("status") != "published":
            raise ProtocolError(str(response.get("error", "publish failed")))
        return message_from_dict(response["message"])


class UdpSender:
    def __init__(self, address: TransportAddress, timeout: float = 5) -> None:
        self.address = address
        self.timeout = timeout

    def publish(self, message: Message) -> Message:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as client:
            client.settimeout(self.timeout)
            client.sendto(
                encode_json_frame({"action": "publish", "message": message_to_dict(message)}),
                (self.address.host, self.address.port),
            )
            response, _ = client.recvfrom(65535)

        data = decode_json_frame(response)
        if data.get("status") != "published":
            raise ProtocolError(str(data.get("error", "publish failed")))
        return message_from_dict(data["message"])


class SocketReceiver:
    def __init__(self, address: TransportAddress, event_type: str, consumer: Any) -> None:
        self.address = address
        self.event_type = event_type
        self.consumer = consumer
        self._connection: socket.socket | None = None
        self._thread: threading.Thread | None = None
        self._ready = threading.Event()

    def start(self) -> None:
        self._connection = socket.create_connection((self.address.host, self.address.port), timeout=5)
        self._connection.sendall(
            encode_json_frame(
                {
                    "action": "subscribe",
                    "event_type": self.event_type,
                    "consumer": self.consumer.name,
                }
            )
        )
        response = _read_json_frame(self._connection)
        if response.get("status") != "subscribed":
            raise ProtocolError(str(response.get("error", "subscription failed")))

        self._connection.settimeout(None)
        self._thread = threading.Thread(target=self._receive_loop, daemon=True)
        self._thread.start()
        self._ready.set()

    def stop(self) -> None:
        if self._connection is not None:
            try:
                self._connection.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            self._connection.close()
        if self._thread is not None:
            self._thread.join(timeout=2)

    def wait_until_ready(self, timeout: float = 2) -> bool:
        return self._ready.wait(timeout)

    def _receive_loop(self) -> None:
        assert self._connection is not None
        while True:
            try:
                request = _read_json_frame(self._connection)
            except (OSError, ProtocolError):
                return

            if request.get("action") != "deliver":
                continue

            try:
                try:
                    self.consumer.handle(message_from_dict(request["message"]))
                except Exception as exc:
                    response = {"action": "nack", "reason": str(exc)}
                else:
                    response = {"action": "ack"}
                self._connection.sendall(encode_json_frame(response))
            except OSError:
                return


class UdpReceiver:
    def __init__(self, address: TransportAddress, event_type: str, consumer: Any) -> None:
        self.address = address
        self.event_type = event_type
        self.consumer = consumer
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._socket.bind(("127.0.0.1", 0))
        self._socket.settimeout(0.2)
        self._running = threading.Event()
        self._ready = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._socket.sendto(
            encode_json_frame(
                {
                    "action": "subscribe",
                    "event_type": self.event_type,
                    "consumer": self.consumer.name,
                }
            ),
            (self.address.host, self.address.port),
        )
        self._socket.settimeout(5)
        response, _ = self._socket.recvfrom(65535)
        data = decode_json_frame(response)
        if data.get("status") != "subscribed":
            raise ProtocolError(str(data.get("error", "subscription failed")))

        self._socket.settimeout(0.2)
        self._running.set()
        self._thread = threading.Thread(target=self._receive_loop, daemon=True)
        self._thread.start()
        self._ready.set()

    def stop(self) -> None:
        if not self._running.is_set():
            return
        self._running.clear()
        if self._thread is not None:
            self._thread.join(timeout=2)
        # Graceful UDP shutdown can explicitly unsubscribe. Crashes are detected by ACK timeout.
        try:
            self._socket.sendto(encode_json_frame({
                "action": "unsubscribe", "event_type": self.event_type, "consumer": self.consumer.name,
            }), (self.address.host, self.address.port))
            self._socket.recvfrom(65535)
        except OSError:
            pass
        self._socket.close()

    def wait_until_ready(self, timeout: float = 2) -> bool:
        return self._ready.wait(timeout)

    def _receive_loop(self) -> None:
        while self._running.is_set():
            try:
                frame, broker_address = self._socket.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                return

            try:
                request = decode_json_frame(frame)
                if request.get("action") != "deliver":
                    continue
                self.consumer.handle(message_from_dict(request["message"]))
            except Exception as exc:
                self._socket.sendto(
                    encode_json_frame({"action": "nack", "reason": str(exc)}),
                    broker_address,
                )
            else:
                self._socket.sendto(encode_json_frame({"action": "ack"}), broker_address)


class _BrokerTCPServer(ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

    owner: SocketBrokerServer


class _BrokerRequestHandler(BaseRequestHandler):
    def handle(self) -> None:
        try:
            request = _read_json_frame(self.request)
            action = request.get("action")
            if action == "subscribe":
                self._subscribe(request)
                return
            if action == "publish":
                self._publish(request)
                return
            self._send_error("unknown action")
        except ProtocolError as exc:
            self._send_error(str(exc))

    def _subscribe(self, request: dict[str, Any]) -> None:
        event_type = str(request.get("event_type", ""))
        consumer_name = str(request.get("consumer", ""))
        if not event_type or not consumer_name:
            raise ProtocolError("subscription requires event_type and consumer")

        owner = self.server.owner
        consumer = RemoteSocketConsumer(consumer_name, self.request, timeout=owner.ack_timeout)
        with owner._consumer_lock:
            owner._consumers.add(consumer)
        try:
            # A worker must not deliver before the client reads its subscription response.
            with consumer._lock:
                owner.register_consumer(event_type, consumer)
                self.request.sendall(encode_json_frame({"status": "subscribed"}))
            consumer.wait_disconnected()
        finally:
            owner.broker.unsubscribe(event_type, consumer)
            consumer.close()
            with owner._consumer_lock:
                owner._consumers.discard(consumer)

    def _publish(self, request: dict[str, Any]) -> None:
        if "message" not in request:
            raise ProtocolError("publish requires message")

        published = self.server.owner.publish(message_from_dict(request["message"]))
        self.request.sendall(
            encode_json_frame({"status": "published", "message": message_to_dict(published)})
        )

    def _send_error(self, message: str) -> None:
        self.request.sendall(encode_json_frame({"status": "error", "error": message}))


def _request(address: TransportAddress, payload: dict[str, Any]) -> dict[str, Any]:
    with socket.create_connection((address.host, address.port), timeout=5) as connection:
        connection.sendall(encode_json_frame(payload))
        return _read_json_frame(connection)


def _read_json_frame(connection: socket.socket, timeout: float | None = None) -> dict[str, Any]:
    chunks: list[bytes] = []
    deadline = None if timeout is None else time.monotonic() + timeout
    original_timeout = connection.gettimeout()
    try:
        while True:
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise socket.timeout("ACK deadline exceeded")
                connection.settimeout(remaining)
            chunk = connection.recv(1)
            if not chunk:
                raise ProtocolError("connection closed before frame was complete")
            if chunk == b"\n":
                return decode_json_frame(b"".join(chunks))
            chunks.append(chunk)
    finally:
        connection.settimeout(original_timeout)
