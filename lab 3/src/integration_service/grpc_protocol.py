from datetime import datetime
from math import isfinite

from src.integration_service.generated import order_rpc_pb2 as wire
from src.integration_service.message import Message
from src.integration_service.protocol import ProtocolError, message_from_dict, message_to_dict


ORDER_TOPICS = frozenset({"order.created", "order.paid", "order.shipped", "order.cancelled"})
MAX_PAYLOAD_DEPTH = 20


def encode_order(message: Message) -> wire.OrderEvent:
    fields = message_to_dict(message)
    payload = fields.pop("payload")
    event = wire.OrderEvent(**fields)
    event.payload.CopyFrom(_encode_value(payload).object_value)
    return event


def decode_order(event: wire.OrderEvent) -> Message:
    for field in ("id", "correlation_id", "aggregate_id"):
        if not getattr(event, field).strip():
            raise ProtocolError(f"{field} is required")
    try:
        timestamp = datetime.fromisoformat(event.timestamp)
    except ValueError as exc:
        raise ProtocolError("timestamp must be an ISO 8601 date-time") from exc
    if timestamp.utcoffset() is None:
        raise ProtocolError("timestamp must include a time zone")
    if event.schema_version < 1 or event.type not in ORDER_TOPICS:
        raise ProtocolError("a positive schema version and a supported order topic are required")
    if not event.HasField("payload"):
        raise ProtocolError("payload is required")

    payload = {key: _decode_value(value, 1) for key, value in event.payload.fields.items()}
    for field in ("order_id", "customer_id"):
        if not isinstance(payload.get(field), str) or not payload[field].strip():
            raise ProtocolError(f"payload.{field} must be a non-empty string")
    amount = payload.get("amount")
    if type(amount) not in (int, float) or amount <= 0:
        raise ProtocolError("payload.amount must be a positive number")
    return message_from_dict({
        "id": event.id, "timestamp": event.timestamp, "correlation_id": event.correlation_id,
        "schema_version": event.schema_version, "aggregate_id": event.aggregate_id,
        "type": event.type, "payload": payload, "attempts": event.attempts,
        "delivery_sequence": event.delivery_sequence,
    })


def _encode_value(value, depth: int = 0) -> wire.Value:
    if depth > MAX_PAYLOAD_DEPTH:
        raise ProtocolError("payload is nested too deeply")
    if value is None:
        result = wire.Value()
        result.null_value.SetInParent()
        return result
    if isinstance(value, bool):
        return wire.Value(bool_value=value)
    if isinstance(value, int) and -(2**63) <= value < 2**63:
        return wire.Value(int_value=value)
    if isinstance(value, float) and isfinite(value):
        return wire.Value(double_value=value)
    if isinstance(value, str):
        return wire.Value(string_value=value)
    if isinstance(value, dict) and all(isinstance(key, str) for key in value):
        return wire.Value(object_value=wire.Payload(fields={
            key: _encode_value(item, depth + 1) for key, item in value.items()
        }))
    if isinstance(value, (list, tuple)):
        return wire.Value(list_value=wire.Values(items=[
            _encode_value(item, depth + 1) for item in value
        ]))
    raise ProtocolError("unsupported payload value")


def _decode_value(value: wire.Value, depth: int):
    if depth > MAX_PAYLOAD_DEPTH:
        raise ProtocolError("payload is nested too deeply")
    kind = value.WhichOneof("kind")
    if kind == "null_value":
        return None
    if kind == "object_value":
        return {key: _decode_value(item, depth + 1) for key, item in value.object_value.fields.items()}
    if kind == "list_value":
        return [_decode_value(item, depth + 1) for item in value.list_value.items]
    if kind == "double_value" and not isfinite(value.double_value):
        raise ProtocolError("payload numbers must be finite")
    if kind is None:
        raise ProtocolError("payload value is missing its type")
    return getattr(value, kind)
