from __future__ import annotations

import json
import sqlite3
import threading
import time
from collections.abc import Iterator
from dataclasses import dataclass, replace
from math import isfinite
from pathlib import Path
from typing import Protocol

from src.integration_service.message import Message
from src.integration_service.protocol import message_from_dict, message_to_dict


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
        offline_ttl: float = 3600.0,
    ) -> None:
        if max_attempts < 1 or retry_backoff < 0 or max_backoff < retry_backoff:
            raise ValueError("invalid retry configuration")
        if not isfinite(offline_ttl) or offline_ttl <= 0:
            raise ValueError("offline delivery TTL must be positive")
        self.max_attempts = max_attempts
        self.retry_backoff = retry_backoff
        self.max_backoff = max_backoff
        self._condition = threading.Condition(threading.RLock())
        self.offline_ttl = offline_ttl
        self._subscribers: dict[str, dict[str, dict[str | None, Consumer]]] = {}
        self._logs: list[LogEntry] = []
        self._active: set[str] = set()
        self._workers: list[threading.Thread] = []
        self._running = False
        if str(storage_path) != ":memory:":
            Path(storage_path).parent.mkdir(parents=True, exist_ok=True)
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
            self._db.execute("BEGIN")
            self._migrate_store()
            self._db.execute("UPDATE deliveries SET state = 'queued' WHERE state = 'inflight'")
            self._db.execute(
                "UPDATE deliveries SET offline_since = ? WHERE state = 'queued' "
                "AND consumer IS NOT NULL AND offline_since IS NULL", (time.time(),),
            )

    def _migrate_store(self) -> None:
        columns = {column[1] for column in self._db.execute("PRAGMA table_info(deliveries)")}
        if "offline_since" not in columns:
            self._db.execute("ALTER TABLE deliveries ADD COLUMN offline_since REAL")
        self._db.execute("CREATE INDEX IF NOT EXISTS deliveries_head ON deliveries(consumer, event_type, id) "
                         "WHERE state = 'queued'")
        self._db.execute("CREATE INDEX IF NOT EXISTS deliveries_offline ON deliveries(offline_since) "
                         "WHERE state = 'queued' AND offline_since IS NOT NULL")
        self._db.execute("CREATE INDEX IF NOT EXISTS deliveries_unassigned ON deliveries(event_type) "
                         "WHERE consumer IS NULL")
        if self._db.execute("SELECT 1 FROM sqlite_master WHERE name = 'accepted_messages'").fetchone():
            return
        self._db.execute("CREATE TABLE accepted_messages (id TEXT PRIMARY KEY, message TEXT NOT NULL)")
        # Older stores only retain messages that still have delivery or DLQ rows.
        for (encoded,) in self._db.execute("SELECT message FROM deliveries ORDER BY id"):
            message = message_from_dict(json.loads(encoded)).with_attempt(0)
            self._db.execute("INSERT OR IGNORE INTO accepted_messages VALUES (?, ?)",
                             (message.id, json.dumps(message_to_dict(message))))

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

    def subscribe(self, event_type: str, consumer: Consumer, *, member_id: str | None = None) -> None:
        with self._condition:
            members = self._subscribers.setdefault(event_type, {}).setdefault(consumer.name, {})
            if not members:
                self._expire_offline_work()
                # Assign the unclaimed backlog and resume this group's pending deliveries.
                with self._db:
                    self._db.execute(
                        "UPDATE deliveries SET consumer = ? WHERE event_type = ? AND consumer IS NULL",
                        (consumer.name, event_type),
                    )
                    self._db.execute(
                        "UPDATE deliveries SET offline_since = NULL WHERE event_type = ? AND consumer = ? "
                        "AND state IN ('queued', 'inflight') AND offline_since IS NOT NULL",
                        (event_type, consumer.name),
                    )
            if members.get(member_id) is consumer:
                return
            members[member_id] = consumer
            self._condition.notify_all()

    def unsubscribe(self, event_type: str, consumer: Consumer) -> None:
        with self._condition, self._db:
            self._unsubscribe(event_type, consumer)

    def _unsubscribe(self, event_type: str, consumer: Consumer) -> None:
        groups = self._subscribers.get(event_type, {})
        members = groups.get(consumer.name, {})
        for member_id, member in members.items():
            if member is consumer:
                break
        else:
            return
        if len(members) == 1:
            self._db.execute(
                "UPDATE deliveries SET offline_since = ? WHERE event_type = ? AND consumer = ? "
                "AND state IN ('queued', 'inflight')", (time.time(), event_type, consumer.name),
            )
            del groups[consumer.name]
        del members[member_id]
        self._condition.notify_all()

    def subscribers_for(self, event_type: str) -> list[Consumer]:
        with self._condition:
            return [member for group in self._subscribers.get(event_type, {}).values() for member in group.values()]

    def publish(self, message: Message) -> Message:
        with self._condition:
            with self._db:
                accepted = self._db.execute(
                    "SELECT message FROM accepted_messages WHERE id = ?", (message.id,),
                ).fetchone()
                if accepted is not None:
                    return message_from_dict(json.loads(accepted[0]))
                self._db.execute("UPDATE metadata SET value = value + 1 WHERE key = 'sequence'")
                sequence = self._db.execute("SELECT value FROM metadata WHERE key = 'sequence'").fetchone()[0]
                # Serialize now so callers cannot mutate a queued payload after acceptance.
                published = replace(message, attempts=0, delivery_sequence=sequence)
                encoded = json.dumps(message_to_dict(published))
                self._db.execute("INSERT INTO accepted_messages VALUES (?, ?)", (message.id, encoded))
                names = list(self._subscribers.get(message.type, {})) or [None]
                self._db.executemany(
                    "INSERT INTO deliveries (message, event_type, consumer) VALUES (?, ?, ?)",
                    [(encoded, message.type, name) for name in names],
                )
            self._logs.append(self._log("PUBLISH", published, None))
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
        return next(self._live_heads(), None) is not None

    def _live_heads(self) -> Iterator[tuple[int, float, str, str]]:
        for topic, groups in self._subscribers.items():
            for name in groups:
                row = self._db.execute(
                    "SELECT id, available_at FROM deliveries WHERE state = 'queued' "
                    "AND consumer = ? AND event_type = ? ORDER BY id LIMIT 1", (name, topic),
                ).fetchone()
                if row is not None:
                    yield row[0], row[1], topic, name

    def _expire_offline_work(self) -> None:
        cutoff = time.time() - self.offline_ttl
        expired = self._db.execute(
            "SELECT message, consumer FROM deliveries WHERE state = 'queued' AND offline_since <= ?",
            (cutoff,),
        ).fetchall()
        if not expired:
            return
        with self._db:
            self._db.execute(
                "UPDATE deliveries SET state = 'dlq', reason = 'consumer offline TTL expired' "
                "WHERE state = 'queued' AND offline_since <= ?", (cutoff,),
            )
        for encoded, name in expired:
            self._logs.append(self._log("DLQ", message_from_dict(json.loads(encoded)), name))

    def _claim(self) -> tuple[int, Message, Consumer] | None:
        self._expire_offline_work()
        heads = {}
        for head in self._live_heads():
            job_id, _, _, name = head
            if name not in self._active and (name not in heads or job_id < heads[name][0]):
                heads[name] = head
        now = time.time()
        ready = min((head for head in heads.values() if head[1] <= now), default=None)
        if ready is None:
            return None
        job_id, _, topic, name = ready
        encoded = self._db.execute("SELECT message FROM deliveries WHERE id = ?", (job_id,)).fetchone()[0]
        previous = message_from_dict(json.loads(encoded))
        message = previous.with_attempt(previous.attempts + 1)
        with self._db:
            self._db.execute("UPDATE deliveries SET state = 'inflight', message = ? WHERE id = ?",
                             (json.dumps(message_to_dict(message)), job_id))
        members = self._subscribers[topic][name]
        member_id = next(iter(members))
        consumer = members.pop(member_id)
        members[member_id] = consumer
        self._active.add(name)
        self._logs.append(self._log("DELIVER", message, name))
        return job_id, message, consumer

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
                with self._db:
                    if failure is None:
                        self._db.execute("DELETE FROM deliveries WHERE id = ?", (job_id,))
                        self._logs.append(self._log("ACK", message, consumer.name))
                    elif isinstance(failure, ConsumerDisconnectedError):
                        self._unsubscribe(message.type, consumer)
                        self._db.execute("UPDATE deliveries SET state = 'queued' WHERE id = ?", (job_id,))
                        self._logs.append(self._log("DISCONNECT", message, consumer.name))
                    else:
                        self._logs.append(self._log("NACK", message, consumer.name))
                        if message.attempts >= self.max_attempts:
                            self._db.execute("UPDATE deliveries SET state = 'dlq', reason = ? WHERE id = ?",
                                             (str(failure), job_id))
                            self._logs.append(self._log("DLQ", message, consumer.name))
                        else:
                            delay = min(self.max_backoff, self.retry_backoff * 2 ** min(message.attempts - 1, 30))
                            self._db.execute("UPDATE deliveries SET state = 'queued', available_at = ?, reason = ? WHERE id = ?",
                                             (time.time() + delay, str(failure), job_id))
                            self._logs.append(self._log("RETRY", message, consumer.name))
            finally:
                self._active.discard(consumer.name)
                self._condition.notify_all()

    @staticmethod
    def _log(action: str, message: Message, consumer: str | None) -> LogEntry:
        return LogEntry(action, message.id, message.correlation_id, consumer, message.attempts)
