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
was already accepted for a receiver, it remains stored until that receiver reconnects under the
same name and topic. Connection loss prints `DISCONNECT` when detected during delivery.
Publisher disconnection prints an error and no message reaches the broker.

## RPC Demo

```bash
python scripts/run_rpc_demo.py
```

Expected output contains an XML-RPC broker URL, one processed order, and `PUBLISH`, `DELIVER`,
`ACK` log entries. This demonstrates the RPC variant required by Part 2.

## Tests

```bash
python -m unittest discover -s tests -p "test_*.py"
```

## Failure Scenario

Processing failures use `FailingBeforeAckConsumer`: the broker logs `NACK`, schedules `RETRY`
with exponential backoff, and eventually records `ACK` or moves the delivery to the durable DLQ.
A disconnected or silent receiver is unsubscribed and its pending deliveries remain on disk.

## Recovery and verification

The demos keep separate SQLite files under `data/`. Restart the same demo with the same store
and receiver names to resume unacknowledged work. The socket demo accepts
`--store data/my-demo.sqlite3` to select a backup file. An in-flight delivery is retried after
restart, so a duplicate is possible when the last ACK was lost.

`tests/integration/test_durable_broker.py` covers pending fan-out recovery, abrupt process exit
inside a delivery, persistent DLQ/attempts/sequence, concurrent publishing, FIFO and retry delays.
`tests/integration/test_async_delivery.py` covers publisher completion before ACK on TCP/UDP/RPC,
TCP silence and partial-frame deadlines, healthy receiver progress, idle disconnect detection,
UDP crash removal and reconnect delivery. No third-party dependencies are required.

The corrected release is recorded in `VERSION` and the annotated Git tag `v1.1.0`.
