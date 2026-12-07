"""Warehouse HTTP controller and transaction-backed employee storage."""

import hmac
import json
import re
import sqlite3
import time
from contextlib import closing, contextmanager
from email.utils import formatdate, parsedate_to_datetime
from pathlib import Path
from urllib.parse import parse_qs
from uuid import uuid4

from src.integration_service.message import Message
from src.integration_service.protocol import message_from_dict, message_to_dict

from .formats import decode_employee, negotiate, representation
from .http import CORRELATION_HEADER, HTTPError, MAX_BODY, Response, encode_json, log_event


SQLITE_MAX_INT = 2**63 - 1
DECIMAL = re.compile(r"[0-9]{1,19}")
PROXY_TOKEN_HEADER = "X-Proxy-Token"
EMPLOYEE_CHANGED = "employee.changed"


class WarehouseStore:
    def __init__(self, path, *, employee_events=False):
        self.path = Path(path)
        self.employee_events = employee_events
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.connection() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS employees (
                    id INTEGER PRIMARY KEY, source TEXT, document TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS changes (
                    revision INTEGER PRIMARY KEY AUTOINCREMENT,
                    source TEXT, modified INTEGER NOT NULL, document TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS changes_source_revision ON changes(source, revision);
                CREATE TABLE IF NOT EXISTS employee_outbox (
                    sequence INTEGER PRIMARY KEY AUTOINCREMENT, message TEXT NOT NULL
                );
            """)

    @contextmanager
    def connection(self):
        # Each request uses its own connection. SQLite serializes write transactions.
        with closing(sqlite3.connect(self.path, timeout=5)) as db, db:
            yield db

    def get(self, employee_id):
        with self.connection() as db:
            row = db.execute("SELECT document FROM employees WHERE id = ?", (employee_id,)).fetchone()
        if row is None:
            raise HTTPError(404, "Employee not found")
        return json.loads(row[0])

    def list(self, offset, limit):
        with self.connection() as db:
            rows = db.execute("SELECT document FROM employees ORDER BY id LIMIT ? OFFSET ?", (limit, offset))
            return [json.loads(document) for (document,) in rows]

    def put(self, employee_id, source, employee, correlation_id=None):
        document = stored_document(employee)
        with self.connection() as db:
            db.execute("BEGIN IMMEDIATE")
            previous = db.execute("SELECT document FROM employees WHERE id = ?", (employee_id,)).fetchone()
            db.execute("""
                INSERT INTO employees (id, source, document) VALUES (?, ?, ?)
                ON CONFLICT(id) DO UPDATE
                SET source = COALESCE(excluded.source, employees.source), document = excluded.document
            """, (employee_id, source, document))
            if self.employee_events and (previous is None or previous[0] != document):
                self.enqueue_event(db, "created" if previous is None else "replaced", employee, correlation_id)
        return 201 if previous is None else 200

    def edit(self, employee_id, patch, correlation_id=None):
        with self.connection() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT source, document FROM employees WHERE id = ?", (employee_id,)).fetchone()
            if row is None:
                raise HTTPError(404, "Employee not found")
            source, document = row
            employee = json.loads(document)
            employee.update(patch)
            updated = stored_document(employee)
            if updated != document:
                db.execute("UPDATE employees SET document = ? WHERE id = ?", (updated, employee_id))
                revision = db.execute("INSERT INTO changes (source, modified, document) VALUES (?, ?, ?)",
                                      (source, int(time.time()), updated)).lastrowid
                if self.employee_events:
                    self.enqueue_event(db, "updated", employee, correlation_id, revision)
        return employee

    @staticmethod
    def enqueue_event(db, operation, employee, correlation_id, revision=None):
        payload = {"operation": operation, "employee": employee}
        if revision is not None:
            payload["revision"] = revision
        message = Message.new(EMPLOYEE_CHANGED, str(employee["id"]), correlation_id or uuid4().hex, payload)
        db.execute("INSERT INTO employee_outbox (message) VALUES (?)", (json.dumps(message_to_dict(message)),))

    def next_event(self):
        with self.connection() as db:
            row = db.execute("SELECT sequence, message FROM employee_outbox ORDER BY sequence LIMIT 1").fetchone()
        if row is not None:
            sequence, message = row
            return sequence, message_from_dict(json.loads(message))

    def confirm_event(self, sequence):
        with self.connection() as db:
            db.execute("DELETE FROM employee_outbox WHERE sequence = ?", (sequence,))

    def changes(self, after, limit, source, since):
        query = "SELECT revision, modified, document FROM changes WHERE revision > ?"
        arguments = [after]
        if source is not None:
            query += " AND source = ?"
            arguments.append(source)
        if since is not None:
            query += " AND modified >= ?"
            arguments.append(since)
        query += " ORDER BY revision LIMIT ?"
        arguments.append(limit + 1)
        with self.connection() as db:
            rows = db.execute(query, arguments).fetchall()
        entries = [
            {"revision": revision, "modified": formatdate(modified, usegmt=True), "employee": json.loads(document)}
            for revision, modified, document in rows[:limit]
        ]
        return {
            "next_after": entries[-1]["revision"] if entries else after,
            "has_more": len(rows) > limit,
            "changes": entries,
        }


def stored_document(employee):
    document = encode_json(employee)
    if len(document) > MAX_BODY:
        raise HTTPError(413, "Stored employee exceeds 64 KiB")
    return document.decode()


def numeric(name, value, minimum=0, maximum=SQLITE_MAX_INT):
    if type(value) is int:
        number = value
    elif isinstance(value, str) and DECIMAL.fullmatch(value):
        number = int(value)
    else:
        raise HTTPError(400, f"{name} must be an integer between {minimum} and {maximum}")
    if not minimum <= number <= maximum:
        raise HTTPError(400, f"{name} must be an integer between {minimum} and {maximum}")
    return number


def parameters(route, target):
    allowed = {"/employee": {"id"}, "/employees": {"offset", "limit"},
               "/update/employees": {"after", "limit", "source"}, "/health": set()}
    try:
        query = parse_qs(target.partition("?")[2], keep_blank_values=True,
                         max_num_fields=5, errors="strict")
    except ValueError as error:
        raise HTTPError(400, "Invalid query parameters") from error
    if query.keys() - allowed[route] or any(len(values) != 1 for values in query.values()):
        raise HTTPError(400, "Unknown or duplicate query parameter")
    return {key: values[0] for key, values in query.items()}


def modified_since(value):
    try:
        parsed = parsedate_to_datetime(value)
        return int(parsed.timestamp()) if parsed.tzinfo is not None else None
    except (ValueError, OverflowError, OSError):
        return None


def source_name(value):
    if value is not None and (not value or len(value) > 254 or not value.isprintable()):
        raise HTTPError(400, "Invalid source name")
    return value


class WarehouseController:
    component = "warehouse"

    def __init__(self, store, name, proxy_token=None):
        self.store = store
        self.name = name
        self.proxy_token = proxy_token

    def handle(self, method, route, target, headers, body):
        if self.proxy_token is not None:
            given = headers.get_all(PROXY_TOKEN_HEADER, [])
            if len(given) != 1 or not hmac.compare_digest(given[0].encode(), self.proxy_token.encode()):
                raise HTTPError(403, "Requests must come through the proxy")
        media_type = negotiate(headers.get_all("Accept"))
        query = parameters(route, target)
        try:
            return self.dispatch(method, route, query, headers, body, media_type)
        except sqlite3.Error as error:
            log_event("warehouse.storage_error", component=self.component, warehouse=self.name,
                      correlationId=headers[CORRELATION_HEADER], error=type(error).__name__)
            raise HTTPError(503, "Warehouse storage is unavailable") from error

    def dispatch(self, method, route, query, headers, body, media_type):
        reply_headers = {"X-Warehouse": self.name}
        status = 200
        if route == "/health":
            root, result = "health", {"status": "ok"}
        elif route == "/employees":
            offset = numeric("offset", query.get("offset", 0))
            limit = numeric("limit", query.get("limit", 50), 1, 100)
            root, result = "employees", self.store.list(offset, limit)
        elif route == "/update/employees":
            after = numeric("after", query.get("after", 0))
            limit = numeric("limit", query.get("limit", 50), 1, 100)
            source = source_name(query.get("source", headers.get("From")))
            conditional_date = headers.get("If-Modified-Since")
            since = modified_since(conditional_date) if conditional_date and "after" not in query else None
            root, result = "updates", self.store.changes(after, limit, source, since)
            reply_headers["Cache-Control"] = "no-store"
            if result["changes"]:
                reply_headers["Last-Modified"] = result["changes"][-1]["modified"]
            elif since is not None:
                return Response(304, headers=reply_headers)
        else:
            root = "employee"
            if method == "GET":
                result = self.store.get(numeric("id", query.get("id"), 1))
            else:
                employee = decode_employee(headers.get("Content-Type", ""), body)
                employee_id = numeric("id", query.get("id", employee.get("id")), 1)
                if "id" in employee and numeric("id", employee["id"], 1) != employee_id:
                    raise HTTPError(400, "Query and document employee IDs differ")
                employee["id"] = employee_id
                if method == "PUT":
                    status = self.store.put(employee_id, source_name(headers.get("From")), employee,
                                            headers[CORRELATION_HEADER])
                    result = employee
                    if status == 201:
                        reply_headers["Location"] = f"/employee/?id={employee_id}"
                else:
                    result = self.store.edit(employee_id, employee, headers[CORRELATION_HEADER])
        return representation(status, media_type, root, result, **reply_headers)
