import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event

import grpc

from src.consumers.order_consumers import BillingConsumer, FailingBeforeAckConsumer, IdempotentConsumer
from src.integration_service.broker import Broker
from src.integration_service.generated import order_rpc_pb2 as wire
from src.integration_service.generated import order_rpc_pb2_grpc as rpc
from src.integration_service.grpc_service import GrpcBrokerServer, GrpcReceiver, GrpcSender
from src.integration_service.message import Message
from src.order_service.producer import PublisherDisconnectedError


def order(order_id: str = "ORD-1", topic: str = "order.created") -> Message:
    return Message.new(
        event_type=topic, aggregate_id=order_id, correlation_id=f"corr-{order_id}",
        payload={"order_id": order_id, "customer_id": "CUST-1", "amount": 25,
                 "extra": [2**60 + 1, True, None, {"name": "test"}]},
    )


@contextmanager
def running_broker(store=":memory:", **kwargs):
    broker = Broker(storage_path=store, retry_backoff=0)
    server = GrpcBrokerServer(broker, **kwargs)
    server.start()
    try:
        yield broker, server.address
    finally:
        server.stop()
        broker.close()


class GrpcServiceTest(unittest.TestCase):
    def test_concurrent_publish_and_topic_routing_with_binary_payload(self) -> None:
        with running_broker() as (broker, address):
            billing = BillingConsumer()
            receiver = GrpcReceiver(address, ["order.created"], billing)
            receiver.start()
            try:
                messages = [order("ORD-1"), order("ORD-2"), order("ORD-3", "order.shipped")]
                with ThreadPoolExecutor(max_workers=3) as pool:
                    published = list(pool.map(GrpcSender(address).publish, messages))
                self.assertEqual(messages, published)
                self.assertEqual({message.delivery_sequence for message in published}, {1, 2, 3})
                self.assertTrue(broker.wait_idle())
                expected = [message.aggregate_id for message in sorted(published, key=lambda m: m.delivery_sequence)
                            if message.type == "order.created"]
                self.assertEqual(billing.processed_orders, expected)
                self.assertEqual(broker.pending_count, 1)
            finally:
                receiver.stop()

    def test_invalid_rpc_does_not_enqueue_or_stop_broker(self) -> None:
        with running_broker() as (broker, address), grpc.insecure_channel(address) as channel:
            stub = rpc.MessageBrokerStub(channel)
            with self.assertRaises(grpc.RpcError) as error:
                stub.Publish(wire.OrderEvent(), timeout=2)
            self.assertEqual(error.exception.code(), grpc.StatusCode.INVALID_ARGUMENT)
            with self.assertRaises(grpc.RpcError) as error:
                stub.Subscribe(wire.Subscription(consumer_name="x", event_types=["unknown"]), timeout=2)
            self.assertEqual(error.exception.code(), grpc.StatusCode.INVALID_ARGUMENT)
            self.assertEqual(broker.pending_count, 0)
            self.assertEqual(GrpcSender(address).publish(order()).delivery_sequence, 1)

    def test_nacks_retry_then_reach_dlq(self) -> None:
        with running_broker() as (broker, address):
            consumer = FailingBeforeAckConsumer(fail_times=3)
            receiver = GrpcReceiver(address, ["order.created"], consumer)
            receiver.start()
            try:
                GrpcSender(address).publish(order())
                self.assertTrue(broker.wait_idle())
                failed, name, reason = broker.dlq[0]
                self.assertEqual((failed.attempts, name), (3, consumer.name))
                self.assertIn("failure before ACK", reason)
                self.assertEqual(sum(entry.action == "RETRY" for entry in broker.logs), 2)
            finally:
                receiver.stop()

    def test_crashed_receiver_recovers_after_broker_restart(self) -> None:
        with TemporaryDirectory() as directory:
            store = Path(directory) / "messages.sqlite3"
            with running_broker(store) as (broker, address):
                receiver = GrpcReceiver(address, ["order.created"], BillingConsumer())
                receiver.start()
                receiver.stop(graceful=False)
                GrpcSender(address).publish(order())
                self.assertTrue(broker.wait_idle())
                self.assertEqual(broker.pending_count, 1)
                self.assertEqual(broker.subscribers_for("order.created"), [])
                self.assertIn("DISCONNECT", [entry.action for entry in broker.logs])

            with self.assertRaises(PublisherDisconnectedError):
                GrpcSender(address).publish(order())

            with running_broker(store) as (broker, address):
                billing = BillingConsumer()
                receiver = GrpcReceiver(address, ["order.created"], billing)
                receiver.start()
                try:
                    self.assertTrue(broker.wait_idle())
                    self.assertEqual(billing.processed_orders, ["ORD-1"])
                    self.assertEqual(broker.pending_count, 0)
                finally:
                    receiver.stop()

    def test_slow_receiver_does_not_block_publish_or_other_receiver(self) -> None:
        entered = Event()
        release = Event()

        class SlowConsumer(IdempotentConsumer):
            def handle(self, message: Message) -> None:
                entered.set()
                release.wait(5)

        with running_broker(ack_timeout=1.0) as (broker, address):
            billing = BillingConsumer()
            slow = GrpcReceiver(address, ["order.created"], SlowConsumer("slow-consumer"))
            fast = GrpcReceiver(address, ["order.created"], billing)
            slow.start()
            fast.start()
            try:
                GrpcSender(address, timeout=0.8).publish(order())
                self.assertTrue(entered.wait(2))
                self.assertTrue(broker.wait_idle(timeout=3))
                self.assertEqual(billing.processed_orders, ["ORD-1"])
                self.assertEqual(broker.pending_count, 1)
                self.assertIn("DISCONNECT", [entry.action for entry in broker.logs])
            finally:
                release.set()
                fast.stop()
                slow.stop()
