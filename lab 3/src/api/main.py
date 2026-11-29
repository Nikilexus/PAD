from src.consumers.order_consumers import (
    AnalyticsConsumer,
    AuditConsumer,
    BillingConsumer,
    FraudConsumer,
    IdempotentConsumer,
    InventoryConsumer,
    LoyaltyConsumer,
    NotificationConsumer,
    ReportingConsumer,
    ShippingConsumer,
    WarehouseConsumer,
)
from src.integration_service.broker import Broker
from src.order_service.producer import MessagePublisher, OrderProducer


def order_subscriptions() -> dict[str, list[IdempotentConsumer]]:
    billing = BillingConsumer()
    warehouse = WarehouseConsumer()
    notification = NotificationConsumer()
    audit = AuditConsumer()
    analytics = AnalyticsConsumer()
    shipping = ShippingConsumer()
    inventory = InventoryConsumer()
    fraud = FraudConsumer()
    loyalty = LoyaltyConsumer()
    reporting = ReportingConsumer()

    return {
        "order.created": [billing, warehouse, notification, audit, analytics, reporting],
        "order.paid": [billing, fraud, loyalty, audit, reporting],
        "order.shipped": [warehouse, shipping, notification, inventory, audit, reporting],
        "order.cancelled": [billing, warehouse, notification, inventory, audit, analytics, reporting],
    }


def order_publishers(broker: MessagePublisher) -> list[OrderProducer]:
    return [
        OrderProducer(broker, name="web-publisher", event_type="order.created"),
        OrderProducer(broker, name="mobile-publisher", event_type="order.created"),
        OrderProducer(broker, name="payment-publisher", event_type="order.paid"),
        OrderProducer(broker, name="shipping-publisher", event_type="order.shipped"),
        OrderProducer(broker, name="support-publisher", event_type="order.cancelled"),
    ]


def build_app(storage_path: str = "data/local-broker.sqlite3") -> tuple[list[OrderProducer], Broker]:
    broker = Broker(max_attempts=3, storage_path=storage_path)
    for topic, consumers in order_subscriptions().items():
        for consumer in consumers:
            broker.subscribe(topic, consumer)
    return order_publishers(broker), broker
