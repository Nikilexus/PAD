from src.consumers.order_consumers import (
    AnalyticsConsumer,
    AuditConsumer,
    BillingConsumer,
    FraudConsumer,
    InventoryConsumer,
    LoyaltyConsumer,
    NotificationConsumer,
    ReportingConsumer,
    ShippingConsumer,
    WarehouseConsumer,
    consumer_store_for,
)
from src.integration_service.broker import Broker
from src.order_service.producer import OrderProducer


def build_app(
    storage_path: str = "data/local-broker.sqlite3", log_path: str | None = None,
) -> tuple[list[OrderProducer], Broker]:
    broker = Broker(max_attempts=3, storage_path=storage_path, log_path=log_path)
    consumer_store = consumer_store_for(storage_path)
    billing = BillingConsumer(consumer_store)
    warehouse = WarehouseConsumer(consumer_store)
    notification = NotificationConsumer(consumer_store)
    audit = AuditConsumer(consumer_store)
    analytics = AnalyticsConsumer(consumer_store)
    shipping = ShippingConsumer(consumer_store)
    inventory = InventoryConsumer(consumer_store)
    fraud = FraudConsumer(consumer_store)
    loyalty = LoyaltyConsumer(consumer_store)
    reporting = ReportingConsumer(consumer_store)

    broker.subscribe("order.created", billing)
    broker.subscribe("order.created", warehouse)
    broker.subscribe("order.created", notification)
    broker.subscribe("order.created", audit)
    broker.subscribe("order.created", analytics)
    broker.subscribe("order.created", reporting)

    broker.subscribe("order.paid", billing)
    broker.subscribe("order.paid", fraud)
    broker.subscribe("order.paid", loyalty)
    broker.subscribe("order.paid", audit)
    broker.subscribe("order.paid", reporting)

    broker.subscribe("order.shipped", warehouse)
    broker.subscribe("order.shipped", shipping)
    broker.subscribe("order.shipped", notification)
    broker.subscribe("order.shipped", inventory)
    broker.subscribe("order.shipped", audit)
    broker.subscribe("order.shipped", reporting)

    broker.subscribe("order.cancelled", billing)
    broker.subscribe("order.cancelled", warehouse)
    broker.subscribe("order.cancelled", notification)
    broker.subscribe("order.cancelled", inventory)
    broker.subscribe("order.cancelled", audit)
    broker.subscribe("order.cancelled", analytics)
    broker.subscribe("order.cancelled", reporting)

    publishers = [
        OrderProducer(broker, name="web-publisher", event_type="order.created"),
        OrderProducer(broker, name="mobile-publisher", event_type="order.created"),
        OrderProducer(broker, name="payment-publisher", event_type="order.paid"),
        OrderProducer(broker, name="shipping-publisher", event_type="order.shipped"),
        OrderProducer(broker, name="support-publisher", event_type="order.cancelled"),
    ]
    return publishers, broker
