import socket
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from xmlrpc.client import Fault

from src.integration_service.broker import Broker, ConsumerDisconnectedError
from src.integration_service.protocol import ProtocolError, decode_json_frame, encode_json_frame
from src.integration_service.rpc_service import RpcBrokerServer, RpcSender
from src.integration_service.socket_transport import (
    RemoteSocketConsumer, SocketBrokerServer, SocketReceiver, SocketSender,
    UdpBrokerServer, UdpSender,
)
from tests.integration.test_durable_broker import RecordingConsumer, new_message


def read_frame(connection: socket.socket) -> dict:
    data = bytearray()
    while True:
        chunk = connection.recv(1)
        if not chunk:
            raise AssertionError("socket closed")
        if chunk == b"\n":
            return decode_json_frame(bytes(data))
        data.extend(chunk)


def wait_for(predicate, timeout: float = 2) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return False


class AsyncDeliveryTest(unittest.TestCase):
    def test_all_transports_reject_string_schema_version_without_coercion(self) -> None:
        for server_class, sender_class, rejection in [
            (SocketBrokerServer, SocketSender, ProtocolError),
            (UdpBrokerServer, UdpSender, ProtocolError),
            (RpcBrokerServer, RpcSender, Fault),
        ]:
            with self.subTest(transport=server_class.__name__):
                broker = Broker(storage_path=":memory:")
                server = server_class(broker)
                server.start()
                try:
                    sender = sender_class(server.address)
                    message = new_message()
                    with self.assertRaisesRegex(rejection, "unsupported schema_version"):
                        sender.publish(replace(message, schema_version="1"))
                    self.assertEqual(broker.pending_count, 0)
                    self.assertEqual(sender.publish(message).delivery_sequence, 1)
                finally:
                    server.stop()
                    broker.close()

    def test_tcp_udp_and_rpc_publish_return_while_consumer_is_blocked(self) -> None:
        for server_class, sender_class in [
            (SocketBrokerServer, SocketSender), (UdpBrokerServer, UdpSender), (RpcBrokerServer, RpcSender),
        ]:
            with self.subTest(transport=server_class.__name__):
                entered, release = threading.Event(), threading.Event()

                class SlowConsumer:
                    name = "slow"

                    def handle(self, message) -> None:
                        entered.set()
                        release.wait(5)

                broker = Broker(storage_path=":memory:")
                broker.subscribe("order.created", SlowConsumer())
                server = server_class(broker)
                server.start()
                try:
                    with ThreadPoolExecutor(max_workers=1) as executor:
                        future = executor.submit(lambda: sender_class(server.address).publish(new_message()))
                        try:
                            self.assertTrue(entered.wait(1))
                            self.assertEqual(future.result(timeout=1).delivery_sequence, 1)
                            self.assertFalse(any(log.action == "ACK" for log in broker.logs))
                        finally:
                            release.set()
                    self.assertTrue(broker.wait_idle())
                finally:
                    release.set()
                    server.stop()
                    broker.close()

    def test_silent_tcp_receiver_times_out_while_healthy_receiver_keeps_working(self) -> None:
        broker = Broker(storage_path=":memory:")
        server = SocketBrokerServer(broker, ack_timeout=0.2)
        server.start()
        healthy = RecordingConsumer("healthy")
        receiver = SocketReceiver(server.address, "order.created", healthy)
        silent = socket.create_connection((server.address.host, server.address.port), timeout=2)
        replacement = None
        try:
            receiver.start()
            silent.sendall(encode_json_frame({"action": "subscribe", "event_type": "order.created", "consumer": "silent"}))
            self.assertEqual(read_frame(silent)["status"], "subscribed")
            first = SocketSender(server.address).publish(new_message(1))
            second = SocketSender(server.address).publish(new_message(2))
            self.assertTrue(broker.wait_idle(timeout=2))
            self.assertEqual([msg.id for msg in healthy.messages], [first.id, second.id])
            self.assertEqual([consumer.name for consumer in broker.subscribers_for("order.created")], ["healthy"])
            self.assertEqual(broker.pending_count, 2)
            self.assertEqual(broker.dlq, [])
            SocketSender(server.address).publish(new_message(3))
            self.assertTrue(broker.wait_idle())
            self.assertEqual(broker.pending_count, 2)  # No new work for the removed receiver.
            recovered = RecordingConsumer("silent")
            replacement = SocketReceiver(server.address, "order.created", recovered)
            replacement.start()
            self.assertTrue(broker.wait_idle())
            self.assertEqual([msg.id for msg in recovered.messages], [first.id, second.id])
            self.assertEqual(broker.pending_count, 0)
        finally:
            silent.close()
            if replacement:
                replacement.stop()
            receiver.stop()
            server.stop()
            broker.close()

    def test_idle_tcp_disconnect_is_detected_before_the_next_publish(self) -> None:
        broker = Broker(storage_path=":memory:")
        server = SocketBrokerServer(broker)
        server.start()
        receiver = SocketReceiver(server.address, "order.created", RecordingConsumer())
        try:
            receiver.start()
            receiver.stop()
            self.assertTrue(wait_for(lambda: not broker.subscribers_for("order.created")))
            SocketSender(server.address).publish(new_message())
            self.assertEqual([log.action for log in broker.logs], ["PUBLISH"])
            self.assertEqual(broker.dlq, [])
        finally:
            server.stop()
            broker.close()

    def test_crashed_udp_receiver_is_removed_after_first_missing_ack(self) -> None:
        broker = Broker(storage_path=":memory:")
        server = UdpBrokerServer(broker)
        server.start()
        crashed = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        crashed.bind(("127.0.0.1", 0))
        crashed.settimeout(2)
        try:
            crashed.sendto(encode_json_frame({"action": "subscribe", "event_type": "order.created", "consumer": "crashed"}),
                           (server.address.host, server.address.port))
            crashed.recvfrom(65535)
            crashed.close()  # No graceful unsubscribe datagram.
            UdpSender(server.address).publish(new_message())
            self.assertTrue(broker.wait_idle())
            self.assertEqual(broker.subscribers_for("order.created"), [])
            UdpSender(server.address).publish(new_message(2))
            self.assertEqual(sum(log.action == "DISCONNECT" for log in broker.logs), 1)
            self.assertEqual(broker.dlq, [])
        finally:
            crashed.close()
            server.stop()
            broker.close()

    def test_tcp_ack_deadline_also_bounds_partial_frames(self) -> None:
        sender, receiver = socket.socketpair()
        remote = RemoteSocketConsumer("drip", sender, timeout=0.15)

        def drip() -> None:
            try:
                read_frame(receiver)
                for byte in b'{"action":"ack"}\n':
                    receiver.sendall(bytes([byte]))
                    time.sleep(0.04)
            except OSError:
                pass

        thread = threading.Thread(target=drip)
        thread.start()
        try:
            started = time.monotonic()
            with self.assertRaises(ConsumerDisconnectedError):
                remote.handle(new_message())
            self.assertLess(time.monotonic() - started, 0.5)
        finally:
            remote.close()
            receiver.close()
            thread.join(timeout=1)
            sender.close()
