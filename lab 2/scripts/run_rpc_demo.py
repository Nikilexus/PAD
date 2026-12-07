import argparse
import sys
from contextlib import ExitStack
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT))

from src.api.main import order_publishers, order_subscriptions
from src.integration_service.broker import Broker
from src.integration_service.grpc_service import DEFAULT_ACK_TIMEOUT, GrpcBrokerServer, GrpcReceiver, GrpcSender


def main() -> None:
    subscriptions = order_subscriptions()
    topics_by_consumer = {}
    for topic, consumers in subscriptions.items():
        for consumer in consumers:
            topics_by_consumer.setdefault(consumer, []).append(topic)

    parser = argparse.ArgumentParser(description="Run the Part 2 gRPC and Protocol Buffers demo.")
    parser.add_argument("--store", default="data/grpc-demo.sqlite3", help="SQLite path or :memory:")
    parser.add_argument("--receiver", action="append", choices=[c.name for c in topics_by_consumer])
    parser.add_argument("--ack-timeout", type=float, default=DEFAULT_ACK_TIMEOUT,
                        help="gRPC callback deadline in seconds (default %(default)s)")
    args = parser.parse_args()

    with ExitStack() as cleanup:
        broker = Broker(max_attempts=3, storage_path=args.store)
        cleanup.callback(broker.close)
        server = GrpcBrokerServer(broker, ack_timeout=args.ack_timeout)
        server.start()
        cleanup.callback(server.stop)

        for consumer, topics in topics_by_consumer.items():
            if args.receiver and consumer.name not in args.receiver:
                continue
            receiver = GrpcReceiver(server.address, topics, consumer)
            receiver.start()
            cleanup.callback(receiver.stop)

        for index, publisher in enumerate(order_publishers(GrpcSender(server.address)), start=1):
            publisher.create_order(
                order_id=f"ORD-RPC-DEMO-{index}", customer_id=f"CUST-{index}",
                amount=25 + index, correlation_id=f"corr-rpc-demo-{index}",
            )
        if not broker.wait_idle(timeout=10):
            raise TimeoutError("delivery jobs did not finish")

        print(f"gRPC broker: {server.address}")
        for consumer in topics_by_consumer:
            if not args.receiver or consumer.name in args.receiver:
                print(f"{consumer.name} processed: {', '.join(consumer.processed_orders) or '-'}")
        print(f"pending deliveries: {broker.pending_count}")
        for entry in broker.logs:
            consumer_name = entry.consumer or "-"
            print(
                f"{entry.action} message={entry.message_id} "
                f"correlation={entry.correlation_id} consumer={consumer_name} "
                f"attempt={entry.attempt}"
            )


if __name__ == "__main__":
    main()
