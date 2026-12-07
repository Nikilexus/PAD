import unittest

from src.consumers.order_consumers import BillingConsumer
from src.integration_service.message import Message


class IdempotentConsumerTest(unittest.TestCase):
    def test_failure_after_writing_effect_rolls_back_effect_and_key(self) -> None:
        class FailingConsumer(BillingConsumer):
            def process(self, message: Message) -> None:
                super().process(message)
                raise RuntimeError("processing failed after writing effect")

        consumer = FailingConsumer(":memory:")
        self.addCleanup(consumer.close)
        message = Message.new("order.created", "ORD-1", "corr-1",
                              {"order_id": "ORD-1", "customer_id": "CUST-1", "amount": 10})

        for _ in range(2):
            with self.assertRaisesRegex(RuntimeError, "processing failed"):
                consumer.handle(message)
            self.assertEqual(consumer.processed_orders, [])
            self.assertEqual(consumer.processed_message_ids, set())

    def test_duplicate_message_is_ignored(self) -> None:
        consumer = BillingConsumer(":memory:")
        self.addCleanup(consumer.close)
        message = Message.new(
            event_type="order.created",
            aggregate_id="ORD-1",
            correlation_id="corr-duplicate",
            payload={"order_id": "ORD-1", "customer_id": "CUST-1", "amount": 10},
        )

        consumer.handle(message)
        consumer.handle(message)

        self.assertEqual(consumer.processed_orders, ["ORD-1"])


if __name__ == "__main__":
    unittest.main()
