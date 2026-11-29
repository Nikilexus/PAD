# PAD Lab 1 - Messaging

Minimal producer-broker-consumer project for observing message delivery, processing confirmation, retry, DLQ and idempotency.

The [PAD Lab 2 runbook](docs/runbook/lab2.md) covers the concurrent HTTP warehouse, reverse proxy, and demo commands.

The [PAD Lab 3 runbook](docs/runbook/lab3.md) covers the AWS migration, managed PostgreSQL, container deployment, CloudFormation, and GitHub Actions.

## Scenario

Five publishers send order events to a broker. Ten subscribers receive the events according to their subscriptions.

- `web-publisher`
- `mobile-publisher`
- `payment-publisher`
- `shipping-publisher`
- `support-publisher`
- `billing-consumer`
- `warehouse-consumer`
- `notification-consumer`
- `audit-consumer`
- `analytics-consumer`
- `shipping-consumer`
- `inventory-consumer`
- `fraud-consumer`
- `loyalty-consumer`
- `reporting-consumer`

## Subscription Table

| Publisher | Event | Subscribers |
| --- | --- | --- |
| `web-publisher` | `order.created` | `billing-consumer`, `warehouse-consumer`, `notification-consumer`, `audit-consumer`, `analytics-consumer`, `reporting-consumer` |
| `mobile-publisher` | `order.created` | `billing-consumer`, `warehouse-consumer`, `notification-consumer`, `audit-consumer`, `analytics-consumer`, `reporting-consumer` |
| `payment-publisher` | `order.paid` | `billing-consumer`, `fraud-consumer`, `loyalty-consumer`, `audit-consumer`, `reporting-consumer` |
| `shipping-publisher` | `order.shipped` | `warehouse-consumer`, `shipping-consumer`, `notification-consumer`, `inventory-consumer`, `audit-consumer`, `reporting-consumer` |
| `support-publisher` | `order.cancelled` | `billing-consumer`, `warehouse-consumer`, `notification-consumer`, `inventory-consumer`, `audit-consumer`, `analytics-consumer`, `reporting-consumer` |

The integration service acts as a broker/adapter and supports:

- message id, timestamp, correlation id and schema version
- FIFO ordering per named consumer across its live subscriptions
- ACK/NACK
- retry with attempt counter and capped exponential backoff
- SQLite backup of pending deliveries, retry state, sequence numbers and DLQ; recovery at restart
- background delivery jobs; publishers wait for durable acceptance, independently of receiver ACKs
- thread-safe broker state and FIFO delivery per consumer across its live subscriptions
- disconnected receiver removal and a configurable TCP ACK deadline (default 1 second)
- idempotent consumers
- dead-letter queue after repeated failure
- correlated structured logs
- exception handling for an unexpectedly disconnected publisher or failing subscriber
- JSON message frames for the socket transport
- selectable TCP or UDP socket sender-broker-receiver communication
- concurrent request handling
- gRPC for sender-to-broker publishing and broker-to-receiver delivery in Part 2

## Objectives Scope

This implementation targets the lab objectives from `Agent mesagerie.pdf`:

- publishers and subscribers communicate through a broker
- five publishers and ten subscribers are configured in code
- one subscriber can receive messages from multiple publishers through topic subscriptions
- subscriber failure is handled with `NACK`, retry and DLQ
- publisher disconnection is handled with a clear exception
- tests prove the normal flow and failure scenarios
- Part 1 includes real TCP and UDP socket adapters using JSON messages
- Part 2 uses typed Protocol Buffers, validates requests at the RPC boundaries, and reuses the broker's topic routing and asynchronous delivery

See `docs/objectifs.md` for a requirement-to-file mapping.

## Project Structure

```text
src/
  api/
  order-service/
  consumers/
  integration-service/
contracts/
tests/
  unit/
  integration/
  contract/
  failure/
deployment/
docs/
  diagrams/
  adr/
  runbook/
scripts/
docker-compose.yml
README.md
```

## Run Demo

```bash
python scripts/run_demo.py
python scripts/run_socket_demo.py
python -m pip install -r requirements.txt
python scripts/run_rpc_demo.py
```

The socket demo opens a terminal menu where you choose TCP or UDP, choose one publisher or
`send all messages`, choose exact receiver targets, and then choose whether nobody disconnects,
exact participants disconnect, or 30-50% of the selected receivers disconnect randomly.

The RPC demo starts five publishers and ten receivers using the subscriptions above. Receivers
register their callback address and topics through gRPC, and broker workers call each matching
receiver's `Deliver` RPC. Each callback returns ACK or NACK. Use `--receiver NAME` to start a
subset of receivers and `--store :memory:` for a transient run. The demo endpoints bind to loopback.
The wire contract is in [contracts/order_rpc.proto](contracts/order_rpc.proto).

## Run Tests

```bash
python -m unittest discover -s tests -p "test_*.py"
```

## Persistence and Delivery Jobs

Version: **1.1.0**, Git tag: **v1.1.0**.

`Broker()` saves its queue to `data/broker.sqlite3` using SQLite transactions and
`synchronous=FULL`. The local, TCP, UDP and gRPC demos use separate files under `data/`.
The socket demo also accepts `--store PATH`. Keep this file to recover after restarting.
Use one broker process per database file. SQLite uses Python's standard library.
Tests explicitly use `:memory:` or temporary database files.

Publishing commits one delivery per currently subscribed receiver before returning `published`.
Four background workers started by each transport server drain the queue. Receiver code and network
ACK waits run outside the broker lock; a slow receiver does not hold that lock. Deliveries to the
same named consumer are serialized in publication order, including retries. Different consumers
can run concurrently. `dispatch_all()` remains available for the local synchronous demo;
`wait_idle()` lets demos and tests wait for live receivers' jobs without delaying publisher responses.

ACK removes that receiver's delivery from disk. NACK schedules a retry after 0.1, 0.2, ... seconds,
capped at 5 seconds; repeated processing failures move the delivery to the persistent DLQ.
On startup, in-flight deliveries become queued again because their ACK may have been lost.
Receiver subscriptions are live connections and must be registered again after restart using the
**same consumer name and event type** to recover pending deliveries. A TCP EOF or ACK timeout
removes the live subscription and retains its unacknowledged work for reconnection. Idle TCP
disconnects are detected as well. UDP and gRPC support graceful unsubscribe. A crashed UDP
receiver is removed after its next missing ACK. The broker removes a gRPC subscription when its
receiver becomes unreachable or a callback reaches the ACK deadline (1 second by default).
Future messages are routed to current subscribers.

When a topic has no subscribers, its messages remain stored and are assigned to the first receiver
that subscribes to that topic. `pending_count` includes these and offline receivers' deliveries;
`wait_idle()` ignores offline work. Call `server.stop()` and then `broker.close()` when shutting down.
For a file backup while stopped, copy the SQLite file; do not delete `data/` if recovery is needed.

## Delivery Guarantee

The broker provides **at-least-once delivery**: a message can be delivered more than once if a consumer fails before ACK or if the broker restarts before recording the ACK. Consumers remember processed message ids during their lifetime to ignore duplicates. This demo's consumer idempotency records are in memory; applications requiring deduplication across consumer restarts must persist those records with their business changes.

`at-most-once` would ACK before processing and risk message loss. This project chooses `at-least-once` because failed processing is retried and unresolved messages move to the DLQ.
