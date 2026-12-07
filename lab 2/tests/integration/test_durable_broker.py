import json
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from src.integration_service.broker import Broker
from src.integration_service.message import Message
from src.integration_service.protocol import message_to_dict


def new_message(index: int = 1) -> Message:
    return Message.new("order.created", f"ORD-{index}", f"corr-{index}", {"order_id": f"ORD-{index}"})


class RecordingConsumer:
    def __init__(self, name: str = "receiver") -> None:
        self.name = name
        self.messages: list[Message] = []

    def handle(self, message: Message) -> None:
        self.messages.append(message)


class DurableBrokerTest(unittest.TestCase):
    def test_legacy_store_deduplicates_messages_already_in_the_queue(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broker.sqlite3"
            message = new_message()
            encoded = {**message_to_dict(message), "attempts": 1, "delivery_sequence": 4}
            with closing(sqlite3.connect(path)) as db, db:
                db.executescript("""
                    CREATE TABLE metadata (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
                    INSERT INTO metadata VALUES ('sequence', 4);
                    CREATE TABLE deliveries (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        message TEXT NOT NULL, event_type TEXT NOT NULL, consumer TEXT,
                        state TEXT NOT NULL DEFAULT 'queued',
                        available_at REAL NOT NULL DEFAULT 0, reason TEXT NOT NULL DEFAULT ''
                    );
                """)
                db.execute("INSERT INTO deliveries (message, event_type, consumer) VALUES (?, ?, ?)",
                           (json.dumps(encoded), "order.created", "receiver"))

            with closing(Broker(storage_path=path)) as broker:
                accepted = broker.publish(message)
                self.assertEqual((accepted.attempts, accepted.delivery_sequence), (0, 4))
                self.assertEqual(broker.pending_count, 1)
                receiver = RecordingConsumer()
                broker.subscribe("order.created", receiver)
                broker.dispatch_all()
                self.assertEqual([item.id for item in receiver.messages], [message.id])
                self.assertEqual(receiver.messages[0].attempts, 2)
                self.assertEqual(broker.publish(new_message(2)).delivery_sequence, 5)

    def test_restart_restores_only_unacknowledged_fanout_and_sequence(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broker.sqlite3"
            broker = Broker(storage_path=path)
            first, offline = RecordingConsumer("first"), RecordingConsumer("offline")
            broker.subscribe("order.created", first)
            broker.subscribe("order.created", offline)
            published = broker.publish(new_message())
            broker.unsubscribe("order.created", offline)
            broker.dispatch_all()
            self.assertEqual(broker.pending_count, 1)
            broker.close()

            restored = Broker(storage_path=path)
            try:
                first, offline = RecordingConsumer("first"), RecordingConsumer("offline")
                restored.subscribe("order.created", first)
                restored.subscribe("order.created", offline)
                restored.dispatch_all()
                self.assertEqual(first.messages, [])
                self.assertEqual([msg.id for msg in offline.messages], [published.id])
                self.assertEqual(restored.pending_count, 0)
                self.assertEqual(restored.publish(new_message(2)).delivery_sequence, 2)
            finally:
                restored.close()

    def test_abrupt_process_exit_recovers_inflight_delivery(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broker.sqlite3"
            # Exit inside handle(), after the claim commits but before an ACK exists.
            script = '''
import os, sys
from src.integration_service.broker import Broker
from src.integration_service.message import Message
class Crash:
    name = "receiver"
    def handle(self, message):
        os._exit(0)
broker = Broker(storage_path=sys.argv[1])
broker.subscribe("order.created", Crash())
broker.publish(Message.new("order.created", "ORD-1", "corr-crash", {}))
broker.dispatch_all()
'''
            subprocess.run([sys.executable, "-c", script, str(path)], check=True, timeout=10)
            with closing(sqlite3.connect(path)) as db:
                self.assertEqual(db.execute("SELECT state FROM deliveries").fetchone()[0], "inflight")
            broker = Broker(storage_path=path)
            try:
                consumer = RecordingConsumer()
                broker.subscribe("order.created", consumer)
                broker.dispatch_all()
                self.assertEqual(len(consumer.messages), 1)
                self.assertEqual(consumer.messages[0].attempts, 2)
                self.assertEqual(broker.pending_count, 0)
            finally:
                broker.close()

    def test_dlq_and_attempt_count_survive_restart(self) -> None:
        class Failing(RecordingConsumer):
            def handle(self, message: Message) -> None:
                raise RuntimeError("processing failure")

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broker.sqlite3"
            broker = Broker(max_attempts=2, retry_backoff=0, storage_path=path)
            broker.subscribe("order.created", Failing())
            published = broker.publish(new_message())
            broker.dispatch_all()
            broker.close()
            broker = Broker(storage_path=path)
            try:
                message, name, reason = broker.dlq[0]
                self.assertEqual((message.id, message.attempts, name), (published.id, 2, "receiver"))
                self.assertEqual(reason, "processing failure")
                self.assertEqual(broker.pending_count, 0)
            finally:
                broker.close()

    def test_no_subscribers_retains_message_until_first_subscription(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broker.sqlite3"
            broker = Broker(storage_path=path)
            published = broker.publish(new_message())
            broker.close()
            broker = Broker(storage_path=path)
            try:
                receiver = RecordingConsumer()
                broker.subscribe("order.created", receiver)
                later = RecordingConsumer("later")
                broker.subscribe("order.created", later)
                broker.dispatch_all()
                self.assertEqual(receiver.messages[0].id, published.id)
                self.assertEqual(later.messages, [])
            finally:
                broker.close()

    def test_offline_deliveries_expire_across_restart(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broker.sqlite3"
            offline, healthy = RecordingConsumer("offline"), RecordingConsumer("healthy")
            with patch("src.integration_service.broker.time.time", return_value=100):
                with closing(Broker(storage_path=path, offline_ttl=10)) as broker:
                    broker.subscribe("order.created", offline)
                    broker.subscribe("order.created", healthy)
                    message = broker.publish(new_message())
                    broker.unsubscribe("order.created", offline)
                    broker.dispatch_all()
                    self.assertEqual([item.id for item in healthy.messages], [message.id])
                    self.assertEqual(broker.pending_count, 1)

            with patch("src.integration_service.broker.time.time", return_value=111):
                with closing(Broker(storage_path=path, offline_ttl=10)) as restored:
                    restored.subscribe("order.created", offline)
                    restored.dispatch_all()
                    expired, name, reason = restored.dlq[0]
                    self.assertEqual((expired.id, name, reason), (message.id, "offline", "consumer offline TTL expired"))
                    self.assertEqual(offline.messages, [])
                    self.assertEqual(restored.pending_count, 0)

    def test_retry_delay_and_attempt_survive_restart(self) -> None:
        class Failing(RecordingConsumer):
            def handle(self, message: Message) -> None:
                raise RuntimeError("try after restart")

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "broker.sqlite3"
            broker = Broker(storage_path=path, retry_backoff=0.4)
            broker.subscribe("order.created", Failing())
            broker.start_workers()
            broker.publish(new_message())
            deadline = time.monotonic() + 2
            while not any(log.action == "RETRY" for log in broker.logs):
                if time.monotonic() > deadline:
                    self.fail("retry was not scheduled")
                time.sleep(0.01)
            broker.close()
            with closing(sqlite3.connect(path)) as db:
                available_at = db.execute("SELECT available_at FROM deliveries").fetchone()[0]
            restored = Broker(storage_path=path)
            try:
                receiver = RecordingConsumer()
                restored.subscribe("order.created", receiver)
                restored.start_workers()
                self.assertTrue(restored.wait_idle())
                self.assertGreaterEqual(time.time(), available_at)
                self.assertEqual(receiver.messages[0].attempts, 2)
            finally:
                restored.close()

    def test_concurrent_publishing_preserves_sequence_and_consumer_fifo(self) -> None:
        broker = Broker(storage_path=":memory:")
        self.addCleanup(broker.close)
        consumers = [RecordingConsumer("first"), RecordingConsumer("second")]
        for consumer in consumers:
            broker.subscribe("order.created", consumer)
        broker.start_workers()
        with ThreadPoolExecutor(max_workers=8) as executor:
            published = list(executor.map(lambda index: broker.publish(new_message(index)), range(80)))
        self.assertTrue(broker.wait_idle())
        self.assertEqual(sorted(msg.delivery_sequence for msg in published), list(range(1, 81)))
        for consumer in consumers:
            self.assertEqual([msg.delivery_sequence for msg in consumer.messages], list(range(1, 81)))
        self.assertEqual(broker.pending_count, 0)

    def test_retry_backoff_does_not_hold_broker_lock_or_delay_other_consumer(self) -> None:
        calls: list[float] = []
        healthy_delivered = threading.Event()

        class Failing(RecordingConsumer):
            def handle(self, message: Message) -> None:
                calls.append(time.monotonic())
                raise RuntimeError("retry me")

        class Healthy(RecordingConsumer):
            def handle(self, message: Message) -> None:
                healthy_delivered.set()

        broker = Broker(storage_path=":memory:", retry_backoff=0.15)
        self.addCleanup(broker.close)
        broker.subscribe("order.created", Failing("failing"))
        broker.subscribe("order.created", Healthy("healthy"))
        broker.start_workers(count=1)
        broker.publish(new_message())
        self.assertTrue(healthy_delivered.wait(0.1))
        self.assertEqual(len(calls), 1)
        self.assertTrue(broker.wait_idle())
        self.assertEqual(len(calls), 3)
        self.assertGreaterEqual(calls[1] - calls[0], 0.14)
        self.assertGreaterEqual(calls[2] - calls[1], 0.29)

    def test_old_disconnect_does_not_remove_replacement_subscription(self) -> None:
        broker = Broker(storage_path=":memory:")
        self.addCleanup(broker.close)
        old, replacement = RecordingConsumer(), RecordingConsumer()
        broker.subscribe("order.created", old)
        broker.subscribe("order.created", replacement)
        broker.unsubscribe("order.created", old)
        broker.publish(new_message())
        broker.dispatch_all()
        self.assertEqual(len(replacement.messages), 1)
        self.assertEqual(old.messages, [])

    def test_payload_snapshot_cannot_be_changed_after_publish(self) -> None:
        broker = Broker(storage_path=":memory:")
        self.addCleanup(broker.close)
        consumer = RecordingConsumer()
        broker.subscribe("order.created", consumer)
        message = new_message()
        broker.publish(message)
        message.payload["order_id"] = "MUTATED"
        broker.dispatch_all()
        self.assertEqual(consumer.messages[0].payload["order_id"], "ORD-1")
