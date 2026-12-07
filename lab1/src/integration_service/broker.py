from __future__ import annotations

import json
import logging
import sqlite3
import threading
import time
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Protocol

from src.integration_service.message import Message
from src.integration_service.order_contract import validate_order_event
from src.integration_service.protocol import ProtocolError, message_from_dict, message_to_dict


class Consumer(Protocol):
    name: str

    def handle(self, message: Message) -> None: ...


class ConsumerDisconnectedError(ConnectionError):
    """Delivery cannot continue until the named consumer reconnects."""


@dataclass(frozen=True)
class LogEntry:
    action: str
    message_id: str
    correlation_id: str
    consumer: str | None
    attempt: int


class Broker:
    """One process owns a store; subscriptions are live, deliveries are durable."""

    def __init__(
        self, max_attempts: int = 3, storage_path: str | Path = "data/broker.sqlite3",
        retry_backoff: float = 0.1, max_backoff: float = 5.0,
        log_path: str | Path | None = None,
    ) -> None:
        if max_attempts < 1 or retry_backoff < 0 or max_backoff < retry_backoff:
            raise ValueError("invalid retry configuration")
        self.max_attempts = max_attempts
        self.retry_backoff = retry_backoff
        self.max_backoff = max_backoff
        self._condition = threading.Condition(threading.RLock())
        self._subscribers: dict[str, dict[str, Consumer]] = {}
        self._logs: list[LogEntry] = []
        self._active: set[str] = set()
        self._workers: list[threading.Thread] = []
        self._running = False
        if str(storage_path) != ":memory:":
            Path(storage_path).parent.mkdir(parents=True, exist_ok=True)
            if log_path is None:
                log_path = f"{storage_path}.jsonl"
        self._event_logger = logging.Logger(__name__, level=logging.INFO)
        self._event_logger.addHandler(logging.NullHandler())
        self._event_sink = None
        if log_path is not None:
            Path(log_path).parent.mkdir(parents=True, exist_ok=True)
            self._event_sink = logging.FileHandler(log_path, encoding="utf-8")
            self._event_logger.addHandler(self._event_sink)
        self._db = sqlite3.connect(str(storage_path), check_same_thread=False)
        self._db.execute("PRAGMA synchronous = FULL")
        self._db.executescript("""
            CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
            INSERT OR IGNORE INTO metadata VALUES ('sequence', 0);
            CREATE TABLE IF NOT EXISTS deliveries (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                message TEXT NOT NULL, event_type TEXT NOT NULL, consumer TEXT,
                state TEXT NOT NULL DEFAULT 'queued',
                available_at REAL NOT NULL DEFAULT 0, reason TEXT NOT NULL DEFAULT ''
            );
        """)
        # A process may have died after sending but before recording the ACK.
        with self._db:
            self._db.execute("UPDATE deliveries SET state = 'queued' WHERE state = 'inflight'")

    @property
    def dlq(self) -> list[tuple[Message, str, str]]:
        with self._condition:
            return [(message_from_dict(json.loads(msg)), name, reason) for msg, name, reason in
                    self._db.execute("SELECT message, consumer, reason FROM deliveries WHERE state = 'dlq' ORDER BY id")]

    @property
    def pending_count(self) -> int:
        with self._condition:
            return self._db.execute("SELECT count(*) FROM deliveries WHERE state != 'dlq'").fetchone()[0]

    @property
    def logs(self) -> list[LogEntry]:
        with self._condition:
            return list(self._logs)

    def subscribe(self, event_type: str, consumer: Consumer) -> None:
        with self._condition:
            self._subscribers.setdefault(event_type, {})[consumer.name] = consumer
            # A topic published with no subscribers is retained for its first subscriber.
            with self._db:
                self._db.execute(
                    "UPDATE deliveries SET consumer = ? WHERE event_type = ? AND consumer IS NULL",
                    (consumer.name, event_type),
                )
            self._condition.notify_all()

    def unsubscribe(self, event_type: str, consumer: Consumer) -> None:
        with self._condition:
            subscribers = self._subscribers.get(event_type, {})
            # An old connection must not remove a newer connection with the same name.
            if subscribers.get(consumer.name) is consumer:
                del subscribers[consumer.name]
            self._condition.notify_all()

    def subscribers_for(self, event_type: str) -> list[Consumer]:
        with self._condition:
            return list(self._subscribers.get(event_type, {}).values())

    def publish(self, message: Message) -> Message:
        validate_order_event(message)
        with self._condition:
            with self._db:
                self._db.execute("UPDATE metadata SET value = value + 1 WHERE key = 'sequence'")
                sequence = self._db.execute("SELECT value FROM metadata WHERE key = 'sequence'").fetchone()[0]
                # Serialize now so callers cannot mutate a queued payload after acceptance.
                published = replace(message, attempts=0, delivery_sequence=sequence)
                try:
                    encoded = json.dumps(message_to_dict(published), allow_nan=False)
                except (TypeError, ValueError, RecursionError) as exc:
                    raise ProtocolError("message must be JSON serializable") from exc
                names = list(self._subscribers.get(message.type, {})) or [None]
                self._db.executemany(
                    "INSERT INTO deliveries (message, event_type, consumer) VALUES (?, ?, ?)",
                    [(encoded, message.type, name) for name in names],
                )
            self._log("PUBLISH", published, None)
            self._condition.notify_all()
            return published

    def start_workers(self, count: int = 4) -> None:
        if count < 1:
            raise ValueError("worker count must be positive")
        with self._condition:
            if self._running:
                return
            self._running = True
            self._workers = [threading.Thread(target=self._work, name=f"broker-worker-{i}", daemon=True)
                             for i in range(count)]
            for worker in self._workers:
                worker.start()

    def stop_workers(self, timeout: float = 6) -> None:
        with self._condition:
            self._running = False
            self._condition.notify_all()
        deadline = time.monotonic() + timeout
        for worker in self._workers:
            worker.join(max(0, deadline - time.monotonic()))
        if any(worker.is_alive() for worker in self._workers):
            raise TimeoutError("delivery worker is still running; pending work remains on disk")
        self._workers = []

    def close(self) -> None:
        self.stop_workers()
        with self._condition:
            self._db.close()
            if self._event_sink is not None:
                self._event_sink.close()

    def health(self) -> dict[str, str]:
        with self._condition:
            if not self._running or not all(worker.is_alive() for worker in self._workers):
                return {"status": "unhealthy"}
            try:
                self._db.execute("SELECT value FROM metadata WHERE key = 'sequence'").fetchone()
            except sqlite3.Error:
                return {"status": "unhealthy"}
            return {"status": "ok"}

    def wait_idle(self, timeout: float = 5) -> bool:
        """Wait for live subscribers' work, including retries; offline work stays stored."""
        deadline = time.monotonic() + timeout
        with self._condition:
            while self._active or self._has_live_work():
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    return False
                self._condition.wait(min(remaining, 0.05))
            return True

    def dispatch_all(self) -> None:
        """Drain synchronously for the local demo, or wait for existing workers."""
        if self._running:
            if not self.wait_idle():
                raise TimeoutError("broker did not become idle")
            return
        while True:
            with self._condition:
                job = self._claim()
                if job is None:
                    if not self._has_live_work():
                        return
                    self._condition.wait(0.05)
                    continue
            self._deliver(*job)

    def _has_live_work(self) -> bool:
        return any(name in self._subscribers.get(topic, {}) for topic, name in
                   self._db.execute("SELECT event_type, consumer FROM deliveries WHERE state = 'queued'"))

    def _claim(self) -> tuple[int, Message, Consumer] | None:
        seen = set(self._active)
        rows = self._db.execute(
            "SELECT id, message, event_type, consumer, available_at FROM deliveries WHERE state = 'queued' ORDER BY id"
        ).fetchall()
        for job_id, encoded, topic, name, available_at in rows:
            if name is None or name in seen:
                continue
            consumer = self._subscribers.get(topic, {}).get(name)
            if consumer is None:
                continue
            seen.add(name)  # Preserve FIFO among live subscriptions, including retry backoff.
            if available_at > time.time():
                continue
            previous = message_from_dict(json.loads(encoded))
            message = previous.with_attempt(previous.attempts + 1)
            with self._db:
                self._db.execute("UPDATE deliveries SET state = 'inflight', message = ? WHERE id = ?",
                                 (json.dumps(message_to_dict(message)), job_id))
            self._active.add(name)
            self._log("DELIVER", message, name)
            return job_id, message, consumer
        return None

    def _work(self) -> None:
        while True:
            with self._condition:
                if not self._running:
                    return
                job = self._claim()
                if job is None:
                    self._condition.wait(0.05)
                    continue
            self._deliver(*job)

    def _deliver(self, job_id: int, message: Message, consumer: Consumer) -> None:
        failure: Exception | None = None
        try:
            consumer.handle(message)
        except Exception as exc:
            failure = exc
        with self._condition:
            try:
                actions = []
                with self._db:
                    if failure is None:
                        self._db.execute("DELETE FROM deliveries WHERE id = ?", (job_id,))
                        actions.append("ACK")
                    elif isinstance(failure, ConsumerDisconnectedError):
                        self.unsubscribe(message.type, consumer)
                        self._db.execute("UPDATE deliveries SET state = 'queued' WHERE id = ?", (job_id,))
                        actions.append("DISCONNECT")
                    else:
                        actions.append("NACK")
                        if message.attempts >= self.max_attempts:
                            self._db.execute("UPDATE deliveries SET state = 'dlq', reason = ? WHERE id = ?",
                                             (str(failure), job_id))
                            actions.append("DLQ")
                        else:
                            delay = min(self.max_backoff, self.retry_backoff * 2 ** min(message.attempts - 1, 30))
                            self._db.execute("UPDATE deliveries SET state = 'queued', available_at = ?, reason = ? WHERE id = ?",
                                             (time.time() + delay, str(failure), job_id))
                            actions.append("RETRY")
                for action in actions:
                    self._log(action, message, consumer.name, str(failure) if failure is not None else None)
            finally:
                self._active.discard(consumer.name)
                self._condition.notify_all()

    def _log(self, action: str, message: Message, consumer: str | None, reason: str | None = None) -> None:
        entry = LogEntry(action, message.id, message.correlation_id, consumer, message.attempts)
        self._logs.append(entry)
        if self._event_sink is not None:
            event = {
                "timestamp": datetime.now(UTC).isoformat(),
                **asdict(entry),
                "event_type": message.type,
                "delivery_sequence": message.delivery_sequence,
            }
            if reason is not None:
                event["reason"] = reason
            self._event_logger.info(json.dumps(event))
