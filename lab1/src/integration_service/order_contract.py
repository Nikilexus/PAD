import json
import math
import re
from datetime import datetime
from pathlib import Path

from src.integration_service.message import Message
from src.integration_service.protocol import ProtocolError


_SCHEMA_PATH = Path(__file__).resolve().parents[2] / "contracts" / "order_event.schema.json"
_PROPERTIES = json.loads(_SCHEMA_PATH.read_text(encoding="utf-8"))["properties"]
_TIMESTAMP = re.compile(
    r"\d{4}-\d{2}-\d{2}T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?"
    r"(?:Z|[+-](?:[01]\d|2[0-3]):[0-5]\d)",
    re.ASCII | re.IGNORECASE,
)


def validate_order_event(message: Message) -> None:
    if type(message.schema_version) is not int or message.schema_version != _PROPERTIES["schema_version"]["const"]:
        raise ProtocolError("unsupported schema_version (expected integer 1)")

    for field in ("id", "correlation_id", "aggregate_id"):
        _require_string(getattr(message, field), field)

    if message.type not in _PROPERTIES["type"]["enum"]:
        raise ProtocolError("unsupported order event type")
    if not isinstance(message.timestamp, str) or not _TIMESTAMP.fullmatch(message.timestamp):
        raise ProtocolError("timestamp must be an RFC 3339 date-time")
    try:
        datetime.fromisoformat(message.timestamp.upper())
    except ValueError as exc:
        raise ProtocolError("timestamp must be an RFC 3339 date-time") from exc

    if not isinstance(message.payload, dict):
        raise ProtocolError("message payload must be an object")
    for field in ("order_id", "customer_id"):
        _require_string(message.payload.get(field), f"payload.{field}")
    amount = message.payload.get("amount")
    if type(amount) not in (int, float) or amount <= 0 or (type(amount) is float and not math.isfinite(amount)):
        raise ProtocolError("payload.amount must be a finite positive number")


def _require_string(value: object, field: str) -> None:
    if not isinstance(value, str) or not value:
        raise ProtocolError(f"{field} must be a non-empty string")
