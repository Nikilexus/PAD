import sqlite3
import threading
from pathlib import Path

from src.integration_service.message import Message


DEFAULT_CONSUMER_STORE = "data/consumers.sqlite3"


def consumer_store_for(broker_store: str | Path) -> str:
    return ":memory:" if str(broker_store) == ":memory:" else f"{broker_store}.consumers.sqlite3"


class IdempotentConsumer:
    def __init__(self, name: str, storage_path: str | Path = DEFAULT_CONSUMER_STORE) -> None:
        self.name = name
        self._lock = threading.RLock()
        if str(storage_path) != ":memory:":
            Path(storage_path).parent.mkdir(parents=True, exist_ok=True)
        self._db = sqlite3.connect(str(storage_path), check_same_thread=False)
        self._db.execute("PRAGMA synchronous = FULL")
        self._db.execute("""
            CREATE TABLE IF NOT EXISTS order_effects (
                consumer TEXT NOT NULL,
                message_id TEXT NOT NULL,
                publisher TEXT NOT NULL,
                event TEXT NOT NULL,
                order_id TEXT NOT NULL,
                PRIMARY KEY (consumer, message_id)
            )
        """)

    def handle(self, message: Message) -> None:
        with self._lock, self._db:
            # Lock writers before checking the key, including other processes using this store.
            self._db.execute("BEGIN IMMEDIATE")
            if self._db.execute(
                "SELECT 1 FROM order_effects WHERE consumer = ? AND message_id = ?",
                (self.name, message.id),
            ).fetchone() is None:
                self.process(message)

    def close(self) -> None:
        with self._lock:
            self._db.close()

    def process(self, message: Message) -> None:
        """Record the order effect and its deduplication key in the same row."""
        publisher = message.payload.get("publisher")
        self._db.execute(
            "INSERT INTO order_effects (consumer, message_id, publisher, event, order_id) VALUES (?, ?, ?, ?, ?)",
            (self.name, message.id, publisher if isinstance(publisher, str) else "unknown-publisher",
             message.type, message.payload["order_id"]),
        )

    @property
    def processed_message_ids(self) -> set[str]:
        return {row[0] for row in self._effects()}

    @property
    def processed_orders(self) -> list[str]:
        return [row[3] for row in self._effects()]

    @property
    def received_messages(self) -> list[dict[str, str]]:
        return [
            {"publisher": publisher, "event": event, "order_id": order_id}
            for _, publisher, event, order_id in self._effects()
        ]

    def _effects(self) -> list[tuple[str, str, str, str]]:
        with self._lock:
            return self._db.execute(
                "SELECT message_id, publisher, event, order_id FROM order_effects WHERE consumer = ? ORDER BY rowid",
                (self.name,),
            ).fetchall()


class BillingConsumer(IdempotentConsumer):
    def __init__(self, storage_path: str | Path = DEFAULT_CONSUMER_STORE) -> None:
        super().__init__("billing-consumer", storage_path)


class WarehouseConsumer(IdempotentConsumer):
    def __init__(self, storage_path: str | Path = DEFAULT_CONSUMER_STORE) -> None:
        super().__init__("warehouse-consumer", storage_path)


class NotificationConsumer(IdempotentConsumer):
    def __init__(self, storage_path: str | Path = DEFAULT_CONSUMER_STORE) -> None:
        super().__init__("notification-consumer", storage_path)


class AuditConsumer(IdempotentConsumer):
    def __init__(self, storage_path: str | Path = DEFAULT_CONSUMER_STORE) -> None:
        super().__init__("audit-consumer", storage_path)


class AnalyticsConsumer(IdempotentConsumer):
    def __init__(self, storage_path: str | Path = DEFAULT_CONSUMER_STORE) -> None:
        super().__init__("analytics-consumer", storage_path)


class ShippingConsumer(IdempotentConsumer):
    def __init__(self, storage_path: str | Path = DEFAULT_CONSUMER_STORE) -> None:
        super().__init__("shipping-consumer", storage_path)


class InventoryConsumer(IdempotentConsumer):
    def __init__(self, storage_path: str | Path = DEFAULT_CONSUMER_STORE) -> None:
        super().__init__("inventory-consumer", storage_path)


class FraudConsumer(IdempotentConsumer):
    def __init__(self, storage_path: str | Path = DEFAULT_CONSUMER_STORE) -> None:
        super().__init__("fraud-consumer", storage_path)


class LoyaltyConsumer(IdempotentConsumer):
    def __init__(self, storage_path: str | Path = DEFAULT_CONSUMER_STORE) -> None:
        super().__init__("loyalty-consumer", storage_path)


class ReportingConsumer(IdempotentConsumer):
    def __init__(self, storage_path: str | Path = DEFAULT_CONSUMER_STORE) -> None:
        super().__init__("reporting-consumer", storage_path)


class FailingBeforeAckConsumer(IdempotentConsumer):
    def __init__(self, fail_times: int, storage_path: str | Path = DEFAULT_CONSUMER_STORE) -> None:
        super().__init__("failing-consumer", storage_path)
        self.fail_times = fail_times
        self.calls = 0

    def process(self, message: Message) -> None:
        self.calls += 1
        if self.calls <= self.fail_times:
            raise RuntimeError("simulated local failure before ACK")
        super().process(message)
