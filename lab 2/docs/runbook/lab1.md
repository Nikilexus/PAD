# Lab 1 Runbook

## Demo

```bash
python scripts/run_demo.py
```

Expected output contains:

- five `PUBLISH` entries (one per configured publisher)
- `DELIVER` and `ACK` for each matching subscriber
- the same `correlation_id` across all log lines

## Socket Demo

```bash
python scripts/run_socket_demo.py
```

The demo asks for:

- transport: TCP or UDP
- publisher: one configured publisher or `send all messages` for all five publishers
- receiver targets: one or more exact receivers, or all receivers
- disconnection mode: none, exact participants, or random 30-50% of selected receivers

With no disconnections, the chosen publisher sends only to the chosen receivers and each target prints
`ACK`. Exact participant disconnection lets you choose the selected publisher or any selected target
receiver. Random receiver disconnection takes 30-50% of selected receivers offline. Connected
receivers print `ACK`; disconnected receivers are removed from live subscriptions. If a delivery
was already accepted for a receiver, it remains stored for reconnection under the same name and
topic until the offline TTL expires. Connection loss prints `DISCONNECT` when detected during delivery.
Publisher disconnection prints an error and no message reaches the broker.

## RPC Demo

```bash
python -m pip install -r requirements.txt
python scripts/run_rpc_demo.py
```

Expect a loopback gRPC address, five `PUBLISH` entries, delivery and ACK entries for matching
subscribers, and zero pending deliveries with the default topology. Each receiver runs a gRPC
callback server. The broker commits each publication before returning the acceptance and runs
callbacks in background workers. The default store is `data/grpc-demo.sqlite3`. Use
`--store :memory:` for transient mode, repeat `--receiver NAME` to select receivers, or set
`--ack-timeout SECONDS` to change the callback deadline. See the [Lab 2 gRPC demo](../../README.md#lab-2-grpc-demo)
for subscription renewal, round-robin delivery and retry behavior.

If the Protocol Buffers contract changes, regenerate the checked-in Python bindings from the
repository root.

```bash
python -m pip install grpcio-tools==1.76.0
python -m grpc_tools.protoc -Isrc/integration_service/generated=contracts --python_out=. --grpc_python_out=. contracts/order_rpc.proto
```

## Tests

```bash
python -m unittest discover -s tests -p "test_*.py"
```

## Failure Scenario

Processing failures use `FailingBeforeAckConsumer`: the broker logs `NACK`, schedules `RETRY`
with exponential backoff, and eventually records `ACK` or moves the delivery to the durable DLQ.
A disconnected receiver is unsubscribed and its pending deliveries remain on disk until the
offline TTL expires. A silent TCP or UDP receiver is also removed. A gRPC ACK timeout schedules a retry.

## Recovery and verification

The demos keep separate SQLite files under `data/`. Restart the same demo with the same store
and receiver names to resume unacknowledged work. The socket demo accepts
`--store data/my-demo.sqlite3` to select a backup file. An in-flight delivery is retried after
restart, so a duplicate is possible when the last ACK was lost.

`tests/integration/test_durable_broker.py` covers pending fan-out recovery, abrupt process exit
inside a delivery, persistent DLQ/attempts/sequence, concurrent publishing, FIFO and retry delays.
`tests/integration/test_async_delivery.py` covers publisher completion before ACK on TCP/UDP/RPC,
TCP silence and partial-frame deadlines, healthy receiver progress, idle disconnect detection,
UDP crash removal and reconnect delivery. `tests/integration/test_grpc_service.py` covers
concurrent gRPC publishing and routing, wire validation, NACK retries and DLQ, deadlines, and
recovery after both receiver disconnection and broker restart.

The corrected release is recorded in `VERSION` and the annotated Git tag `v1.1.0`.
