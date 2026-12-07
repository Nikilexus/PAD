import json
import unittest
from dataclasses import replace
from pathlib import Path

from src.integration_service.broker import Broker
from src.integration_service.message import Message
from src.integration_service.protocol import ProtocolError


class OrderEventContractTest(unittest.TestCase):
    def test_order_event_contract_declares_lab_metadata(self) -> None:
        schema = json.loads(Path("contracts/order_event.schema.json").read_text())

        for field in [
            "id",
            "timestamp",
            "correlation_id",
            "schema_version",
            "aggregate_id",
            "type",
            "payload",
        ]:
            self.assertIn(field, schema["required"])
        self.assertEqual(schema["properties"]["schema_version"]["const"], 1)

    def test_sample_message_matches_contract_shape(self) -> None:
        message = Message.new(
            event_type="order.created",
            aggregate_id="ORD-1",
            correlation_id="corr-1",
            payload={"order_id": "ORD-1", "customer_id": "CUST-1", "amount": 15},
        )

        broker = Broker(storage_path=":memory:")
        self.addCleanup(broker.close)
        self.assertEqual(broker.publish(message).delivery_sequence, 1)

    def test_broker_rejects_invalid_events_before_queueing_or_allocating_sequence(self) -> None:
        broker = Broker(storage_path=":memory:")
        self.addCleanup(broker.close)
        message = Message.new("order.created", "ORD-1", "corr-1",
                              {"order_id": "ORD-1", "customer_id": "CUST-1", "amount": 15})
        invalid = {
            "future version": replace(message, schema_version=2),
            "string version": replace(message, schema_version="1"),
            "boolean version": replace(message, schema_version=True),
            "empty id": replace(message, id=""),
            "numeric correlation id": replace(message, correlation_id=1),
            "invalid timestamp": replace(message, timestamp="2026-02-31T12:00:00Z"),
            "missing timezone": replace(message, timestamp="2026-02-15T12:00:00"),
            "invalid offset": replace(message, timestamp="2026-02-15T12:00:00+00:99"),
            "unknown event type": replace(message, type="order.unknown"),
            "missing payload fields": replace(message, payload={"order_id": "ORD-1"}),
            "boolean amount": replace(message, payload={**message.payload, "amount": True}),
            "zero amount": replace(message, payload={**message.payload, "amount": 0}),
            "infinite amount": replace(message, payload={**message.payload, "amount": float("inf")}),
            "non-JSON extension": replace(message, payload={**message.payload, "extra": object()}),
        }
        for label, candidate in invalid.items():
            with self.subTest(label=label), self.assertRaises(ProtocolError):
                broker.publish(candidate)
        self.assertEqual(broker.pending_count, 0)
        self.assertEqual(broker.logs, [])
        self.assertEqual(broker.publish(message).delivery_sequence, 1)


if __name__ == "__main__":
    unittest.main()
