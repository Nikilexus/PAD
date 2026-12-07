"""Capture Lab 3 verification evidence against local HTTP and TCP servers."""

import argparse
import http.client
import json
import logging
import math
import platform
import statistics
import tempfile
import time
from contextlib import ExitStack, contextmanager
from pathlib import Path
from queue import Queue
from threading import Thread

from src.integration_service.broker import Broker
from src.integration_service.socket_transport import SocketBrokerServer, SocketReceiver, SocketSender
from src.web_proxy.http import LabHTTPServer
from src.web_proxy.proxy import Backend, ProxyController
from src.web_proxy.relay import publish_next
from src.web_proxy.warehouse import EMPLOYEE_CHANGED, WarehouseController, WarehouseStore


TOKEN = "lab3-local-demo"
EMPLOYEE = "/employee?id=1"
UPSTREAM_TIMEOUT = 0.25
SLOW_DELAY = 0.75


class SlowWarehouse(WarehouseController):
    def handle(self, method, route, target, headers, body):
        time.sleep(SLOW_DELAY)
        return super().handle(method, route, target, headers, body)


@contextmanager
def serving(controller, *, single_request=False):
    with LabHTTPServer(("127.0.0.1", 0), controller, single_request=single_request) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01})
        thread.start()
        try:
            yield Backend(*server.server_address)
        finally:
            server.shutdown()
            thread.join()


def exchange(endpoint, correlation_id, method="GET", target=EMPLOYEE, document=None):
    headers = {"X-Correlation-ID": correlation_id}
    body = None
    if document is not None:
        headers["Content-Type"] = "application/json"
        body = json.dumps(document).encode()
    connection = http.client.HTTPConnection(endpoint.host, endpoint.port, timeout=5)
    started = time.perf_counter()
    try:
        connection.request(method, target, body=body, headers=headers)
        with connection.getresponse() as reply:
            payload = json.loads(reply.read())
            elapsed_ms = (time.perf_counter() - started) * 1000
            assert reply.getheader("X-Correlation-ID") == correlation_id, correlation_id
            return {"correlationId": correlation_id, "status": reply.status, "warehouse": reply.getheader("X-Warehouse"),
                    "cache": reply.getheader("X-Cache"), "elapsedMs": round(elapsed_ms, 3), "body": payload}
    finally:
        connection.close()


def verify_scenarios(stack, store, healthy):
    def proxy(*backends):
        return stack.enter_context(serving(ProxyController(backends, TOKEN, upstream_timeout=UPSTREAM_TIMEOUT)))

    with serving(WarehouseController(store, "dw-alternate", TOKEN), single_request=True) as alternate:
        cache_proxy = proxy(healthy, alternate)
        created = exchange(cache_proxy, "seed", "PUT", document={"name": "Ana"})
        miss = exchange(cache_proxy, "cache-miss")
        hit = exchange(cache_proxy, "cache-hit")
        edit = exchange(cache_proxy, "employee-edit", "POST", document={"team": "Ops"})
        invalidation = exchange(cache_proxy, "after-edit")
        assert (created["status"], miss["status"], hit["status"], edit["status"], invalidation["status"]) == (201, 200, 200, 200, 200)
        assert (miss["cache"], hit["cache"], invalidation["cache"]) == ("MISS", "HIT", "MISS")
        assert hit["body"] == miss["body"] == {"id": 1, "name": "Ana"}
        assert invalidation["body"] == edit["body"] == {"id": 1, "name": "Ana", "team": "Ops"}
        failover_proxy = proxy(alternate, healthy)
    failover = exchange(failover_proxy, "dw-stopped")
    assert (failover["status"], failover["warehouse"], failover["body"]) == (200, "dw-healthy", edit["body"])

    with serving(SlowWarehouse(store, "dw-slow", TOKEN), single_request=True) as slow:
        slow_read = exchange(proxy(slow, healthy), "dw-slow-read")
        slow_write = exchange(proxy(slow, healthy), "dw-slow-write", "POST", document={"team": "Finance"})
    deadline = time.monotonic() + 2
    while store.get(1)["team"] != "Finance" and time.monotonic() < deadline:
        time.sleep(0.02)
    revisions = store.changes(0, 10, None, None)["changes"]
    assert (slow_read["status"], slow_read["warehouse"]) == (200, "dw-healthy")
    assert slow_write["status"] == 502
    assert [change["employee"]["team"] for change in revisions] == ["Ops", "Finance"]
    return {"cache": [created, miss, hit, edit, invalidation], "stoppedWarehouse": failover,
            "slowWarehouse": {"delayMs": SLOW_DELAY * 1000, "timeoutMs": UPSTREAM_TIMEOUT * 1000,
                              "read": slow_read, "write": slow_write, "committedRevisions": revisions}}


def verify_broker(store, path):
    received = Queue()

    class EmployeeSubscriber:
        name = "lab3-verification"

        def handle(self, message):
            received.put({"messageId": message.id, "correlationId": message.correlation_id, "type": message.type,
                          "aggregateId": message.aggregate_id, "payload": message.payload})

    with ExitStack() as stack:
        broker = Broker(storage_path=path)
        stack.callback(broker.close)
        server = SocketBrokerServer(broker)
        server.start()
        stack.callback(server.stop)
        subscriber = SocketReceiver(server.address, EMPLOYEE_CHANGED, EmployeeSubscriber())
        stack.callback(subscriber.stop)
        subscriber.start()
        sender = SocketSender(server.address)
        for _ in range(3):
            assert publish_next(store, sender)
        assert store.next_event() is None
        assert broker.wait_idle() and broker.pending_count == 0
        events = [received.get(timeout=1) for _ in range(3)]
        assert [event["correlationId"] for event in events] == ["seed", "employee-edit", "dw-slow-write"]
        return {"events": events, "brokerActions": [entry.action for entry in broker.logs]}


def verify_trace(path):
    records = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    for correlation_id, expected in {
        "dw-stopped": ["connect_error", "response"],
        "dw-slow-read": ["transport_error", "response"],
        "dw-slow-write": ["transport_error"],
    }.items():
        attempts = [record["outcome"] for record in records
                    if record["event"] == "proxy.upstream" and record["correlationId"] == correlation_id]
        assert attempts == expected, (correlation_id, attempts)
    assert [record["component"] for record in records if record["correlationId"] == "cache-hit"] == ["proxy"]


def benchmark(stack, backend, count):
    results = {}
    for mode, ttl, expected in (("withoutCache", 0, "BYPASS"), ("withCache", 120, "HIT")):
        proxy = stack.enter_context(serving(ProxyController([backend], TOKEN, cache_ttl=ttl)))
        for i in range(5):
            exchange(proxy, f"{mode}-warmup-{i}")
        started = time.perf_counter()
        measurements = [exchange(proxy, f"{mode}-{i}") for i in range(count)]
        duration = time.perf_counter() - started
        assert all(row["status"] == 200 and row["cache"] == expected for row in measurements), mode
        durations = sorted(row["elapsedMs"] for row in measurements)
        results[mode] = {"ttlSeconds": ttl, "requests": count, "cacheStatus": expected,
                         "medianMs": statistics.median(durations), "p95Ms": durations[math.ceil(count * 0.95) - 1],
                         "requestsPerSecond": round(count / duration, 2)}
    return {"python": platform.python_version(), "os": platform.system(), "processor": platform.machine(),
            "method": "Sequential loopback GETs, one new client connection per request, 5 warmups per mode, same DW and document",
            **results}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("docs/evidence"))
    parser.add_argument("--requests", type=int, default=200)
    args = parser.parse_args()
    if args.requests < 1:
        parser.error("--requests must be positive")
    args.output.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("lab3")
    logger.setLevel(logging.INFO)
    with tempfile.TemporaryDirectory() as directory, ExitStack() as stack:
        store = WarehouseStore(Path(directory) / "warehouse.sqlite3", employee_events=True)
        healthy = stack.enter_context(serving(WarehouseController(store, "dw-healthy", TOKEN), single_request=True))
        trace_path = args.output / "requests.jsonl"
        handler = logging.FileHandler(trace_path, mode="w", encoding="utf-8")
        logger.addHandler(handler)
        try:
            scenarios = verify_scenarios(stack, store, healthy)
            broker = verify_broker(store, Path(directory) / "broker.sqlite3")
        finally:
            logger.removeHandler(handler)
            handler.close()
        verify_trace(trace_path)
        logger.setLevel(logging.WARNING)
        metrics = benchmark(stack, healthy, args.requests)
    for name, data in (("scenarios", scenarios), ("broker", broker), ("cache-benchmark", metrics)):
        (args.output / f"{name}.json").write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    print(f"Verified Lab 3 scenarios and saved evidence in {args.output}")


if __name__ == "__main__":
    main()
