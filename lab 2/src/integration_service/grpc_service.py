from __future__ import annotations

import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from math import isfinite
from threading import Event, Lock, Thread
from uuid import uuid4

import grpc
from google.protobuf.empty_pb2 import Empty

from src.integration_service.broker import Broker, Consumer, ConsumerDisconnectedError
from src.integration_service.generated import order_rpc_pb2 as wire
from src.integration_service.generated import order_rpc_pb2_grpc as rpc
from src.integration_service.grpc_protocol import ORDER_TOPICS, decode_order, encode_order
from src.integration_service.message import Message
from src.integration_service.protocol import ProtocolError
from src.order_service.producer import PublisherDisconnectedError

DEFAULT_ACK_TIMEOUT = 5.0


def _address(host: str, port: int) -> str:
    return f"[{host}]:{port}" if ":" in host else f"{host}:{port}"


_RETRYABLE_STATUSES = {
    grpc.StatusCode.DEADLINE_EXCEEDED,
    grpc.StatusCode.UNAVAILABLE,
}


class _RemoteConsumer:
    def __init__(self, name: str, address: str, registration_id: str, ack_timeout: float,
                 disconnect: Callable[[_RemoteConsumer], None]) -> None:
        self.name = name
        self.address = address
        self.registration_id = registration_id
        self.ack_timeout = ack_timeout
        self.topics: set[str] = set()
        self._disconnect = disconnect
        self._channel = grpc.insecure_channel(address)
        self._stub = rpc.MessageReceiverStub(self._channel)
        self._lock = Lock()
        self._retired = False
        self._delivering = False

    def close(self) -> None:
        with self._lock:
            self._retired = True
            if not self._delivering:
                self._channel.close()

    def handle(self, message: Message) -> None:
        with self._lock:
            if self._retired:
                raise ConsumerDisconnectedError(f"{self.name}: registration closed")
            self._delivering = True
        try:
            result = self._stub.Deliver(encode_order(message), timeout=self.ack_timeout)
        except grpc.RpcError as exc:
            if exc.code() == grpc.StatusCode.UNAVAILABLE:
                self._disconnect(self)
                raise ConsumerDisconnectedError(f"{self.name}: UNAVAILABLE") from exc
            raise RuntimeError(f"{self.name}: {exc.code().name}: {exc.details()}") from exc
        finally:
            with self._lock:
                self._delivering = False
                if self._retired:
                    self._channel.close()
        if result.WhichOneof("outcome") != "ack":
            raise RuntimeError(result.nack or "receiver returned no ACK")


class GrpcBrokerServer(rpc.MessageBrokerServicer):
    def __init__(
        self, broker: Broker, host: str = "127.0.0.1", port: int = 0, ack_timeout: float = DEFAULT_ACK_TIMEOUT
    ) -> None:
        if not isfinite(ack_timeout) or ack_timeout <= 0:
            raise ValueError("ACK timeout must be positive")
        self.broker = broker
        self.ack_timeout = ack_timeout
        self._subscriptions = Lock()
        self._receivers: dict[tuple[str, str], _RemoteConsumer] = {}
        self._stopping = False
        self._server = grpc.server(ThreadPoolExecutor(max_workers=8))
        rpc.add_MessageBrokerServicer_to_server(self, self._server)
        self.address = _address(host, self._server.add_insecure_port(_address(host, port)))

    def start(self) -> None:
        self.broker.start_workers()
        self._server.start()

    def stop(self) -> None:
        with self._subscriptions:
            self._stopping = True
        self._server.stop(grace=0).wait()
        self.broker.stop_workers(timeout=self.ack_timeout + 1)
        with self._subscriptions:
            for consumer in list(self._receivers.values()):
                self._unsubscribe(consumer, consumer.topics)

    def Publish(self, request: wire.OrderEvent, context: grpc.ServicerContext) -> wire.OrderEvent:
        try:
            message = decode_order(request)
        except ProtocolError as exc:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        return encode_order(self.broker.publish(message))

    def Subscribe(self, request: wire.Subscription, context: grpc.ServicerContext) -> Empty:
        self._validate_subscription(request, context)
        if (
            not request.callback_host
            or any(not (char.isascii() and (char.isalnum() or char in ".:-")) for char in request.callback_host)
            or not 0 < request.callback_port <= 65535
        ):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "a callback host and port are required")
        key = request.consumer_name, request.registration_id
        address = _address(request.callback_host, request.callback_port)
        with self._subscriptions:
            if self._stopping:
                context.abort(grpc.StatusCode.UNAVAILABLE, "broker is stopping")
            consumer = self._receivers.get(key)
            if consumer is None:
                consumer = _RemoteConsumer(
                    request.consumer_name, address, request.registration_id, self.ack_timeout, self._disconnect,
                )
                self._receivers[key] = consumer
            elif consumer.address != address:
                context.abort(grpc.StatusCode.INVALID_ARGUMENT, "registration ID already has a callback address")
            for topic in set(request.event_types) - consumer.topics:
                self.broker.subscribe(topic, consumer, member_id=consumer.registration_id)
                consumer.topics.add(topic)
        return Empty()

    def Unsubscribe(self, request: wire.Subscription, context: grpc.ServicerContext) -> Empty:
        self._validate_subscription(request, context)
        with self._subscriptions:
            key = request.consumer_name, request.registration_id
            consumer = self._receivers.get(key)
            if consumer is not None:
                self._unsubscribe(consumer, set(request.event_types))
        return Empty()

    def _disconnect(self, consumer: _RemoteConsumer) -> None:
        with self._subscriptions:
            if self._receivers.get((consumer.name, consumer.registration_id)) is consumer:
                self._unsubscribe(consumer, consumer.topics)

    def _unsubscribe(self, consumer: _RemoteConsumer, topics: set[str]) -> None:
        for topic in consumer.topics & topics:
            self.broker.unsubscribe(topic, consumer)
            consumer.topics.remove(topic)
        if not consumer.topics:
            del self._receivers[consumer.name, consumer.registration_id]
            consumer.close()

    @staticmethod
    def _validate_subscription(request: wire.Subscription, context: grpc.ServicerContext) -> None:
        if not request.consumer_name.strip() or not request.registration_id.strip():
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "consumer name and registration ID are required")
        if not request.event_types or not ORDER_TOPICS.issuperset(request.event_types):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "at least one supported order topic is required")


class GrpcSender:
    def __init__(self, address: str, timeout: float = 3.0, max_attempts: int = 3,
                 retry_backoff: float = 0.1) -> None:
        if max_attempts < 1 or not isfinite(retry_backoff) or retry_backoff < 0:
            raise ValueError("invalid publish retry configuration")
        self.address = address
        self.timeout = timeout
        self.max_attempts = max_attempts
        self.retry_backoff = retry_backoff

    def publish(self, message: Message) -> Message:
        request = encode_order(message)
        with grpc.insecure_channel(self.address) as channel:
            stub = rpc.MessageBrokerStub(channel)
            for attempt in range(1, self.max_attempts + 1):
                try:
                    result = stub.Publish(request, timeout=self.timeout, wait_for_ready=attempt > 1)
                    return decode_order(result)
                except grpc.RpcError as exc:
                    status = exc.code()
                    if status == grpc.StatusCode.INVALID_ARGUMENT:
                        raise ProtocolError(exc.details()) from exc
                    if status == grpc.StatusCode.CANCELLED or (
                        status in _RETRYABLE_STATUSES and attempt == self.max_attempts
                    ):
                        raise PublisherDisconnectedError("publish was not confirmed by the gRPC broker") from exc
                    if status not in _RETRYABLE_STATUSES:
                        raise
                    time.sleep(min(5.0, self.retry_backoff * 2 ** min(attempt - 1, 30)))


class GrpcReceiver(rpc.MessageReceiverServicer):
    def __init__(
        self, broker_address: str, event_types: list[str], consumer: Consumer,
        host: str = "127.0.0.1", port: int = 0, callback_host: str | None = None,
        refresh_interval: float = 1.0,
    ) -> None:
        if not isfinite(refresh_interval) or refresh_interval <= 0:
            raise ValueError("subscription refresh interval must be positive")
        self._channel = grpc.insecure_channel(broker_address)
        self._broker = rpc.MessageBrokerStub(self._channel)
        self._refresh_interval = refresh_interval
        self._stopping = Event()
        self._refresh = Thread(target=self._renew_subscription, name="grpc-subscription-refresh", daemon=True)
        self.consumer = consumer
        self._handler_lock = Lock()
        self._server = grpc.server(ThreadPoolExecutor(max_workers=4))
        rpc.add_MessageReceiverServicer_to_server(self, self._server)
        bound_port = self._server.add_insecure_port(_address(host, port))
        self._request = wire.Subscription(
            consumer_name=consumer.name, event_types=event_types, callback_host=callback_host or host,
            callback_port=bound_port, registration_id=uuid4().hex,
        )

    def start(self) -> None:
        self._server.start()
        try:
            self._broker.Subscribe(self._request, timeout=3)
        except grpc.RpcError:
            self._server.stop(grace=0).wait()
            self._channel.close()
            raise
        self._refresh.start()

    def _renew_subscription(self) -> None:
        while not self._stopping.wait(self._refresh_interval):
            try:
                self._broker.Subscribe(self._request, timeout=3)
            except grpc.RpcError as exc:
                if exc.code() not in _RETRYABLE_STATUSES:
                    return

    def stop(self, graceful: bool = True) -> None:
        self._stopping.set()
        if self._refresh.ident is not None:
            self._refresh.join()
        try:
            if graceful:
                self._broker.Unsubscribe(self._request, timeout=3)
        except grpc.RpcError as exc:
            if exc.code() not in _RETRYABLE_STATUSES:
                raise
        finally:
            self._channel.close()
            # Cancel immediately. A user handler already executing may still finish locally.
            self._server.stop(grace=0).wait()

    def Deliver(self, request: wire.OrderEvent, context: grpc.ServicerContext) -> wire.DeliveryResult:
        try:
            message = decode_order(request)
        except ProtocolError as exc:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        if message.type not in self._request.event_types:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "receiver is not subscribed to this topic")
        with self._handler_lock:
            if not context.is_active():
                context.abort(grpc.StatusCode.CANCELLED, "delivery RPC expired")
            try:
                self.consumer.handle(message)
            except Exception as exc:
                return wire.DeliveryResult(nack=str(exc))
        result = wire.DeliveryResult()
        result.ack.SetInParent()
        return result
