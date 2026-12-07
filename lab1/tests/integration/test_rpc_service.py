import json
import unittest
from urllib.error import HTTPError
from urllib.request import urlopen

from src.consumers.order_consumers import BillingConsumer
from src.integration_service.broker import Broker
from src.integration_service.message import Message
from src.integration_service.rpc_service import RpcBrokerServer, RpcSender


class RpcServiceTest(unittest.TestCase):
    def test_health_endpoint_checks_live_broker_workers(self) -> None:
        broker = Broker(storage_path=":memory:")
        self.addCleanup(broker.close)
        server = RpcBrokerServer(broker)
        server.start()
        self.addCleanup(server.stop)
        url = f"http://{server.address.host}:{server.address.port}/health"

        with urlopen(url, timeout=2) as response:
            self.assertEqual(response.status, 200)
            self.assertEqual(json.load(response), {"status": "ok"})

        broker.stop_workers()
        with self.assertRaises(HTTPError) as failure:
            urlopen(url, timeout=2)
        with failure.exception as response:
            self.assertEqual(response.code, 503)
            self.assertEqual(json.load(response), {"status": "unhealthy"})

    def test_rpc_sender_invokes_broker_remotely(self) -> None:
        broker = Broker(storage_path=":memory:")
        self.addCleanup(broker.close)
        consumer = BillingConsumer(":memory:")
        self.addCleanup(consumer.close)
        broker.subscribe("order.created", consumer)
        server = RpcBrokerServer(broker)
        server.start()

        try:
            message = Message.new(
                event_type="order.created",
                aggregate_id="ORD-RPC",
                correlation_id="corr-rpc",
                payload={"order_id": "ORD-RPC", "customer_id": "CUST-1", "amount": 18},
            )

            published = RpcSender(server.address).publish(message)
            self.assertTrue(broker.wait_idle())

            self.assertEqual(published.delivery_sequence, 1)
            self.assertEqual(consumer.processed_orders, ["ORD-RPC"])
            self.assertEqual([entry.action for entry in broker.logs], ["PUBLISH", "DELIVER", "ACK"])
        finally:
            server.stop()


if __name__ == "__main__":
    unittest.main()
