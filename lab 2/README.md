# PAD Labs 1 and 2 - Messaging

Minimal producer-broker-consumer project for observing message delivery, processing confirmation, retry, DLQ and idempotency.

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
- FIFO ordering per consumer name across its live subscriptions
- ACK/NACK
- retry with attempt counter and capped exponential backoff
- SQLite backup of pending deliveries, retry state, sequence numbers and DLQ; recovery at restart
- background delivery jobs; publishers wait for durable acceptance, independently of receiver ACKs
- thread-safe broker state and round-robin selection among gRPC receivers that share a name and topic
- disconnected receiver removal and a configurable TCP ACK deadline (default 1 second)
- idempotent consumers
- dead-letter queue after repeated failure
- correlated structured logs
- exception handling for an unexpectedly disconnected publisher or failing subscriber
- JSON message frames for the socket transport
- selectable TCP or UDP socket sender-broker-receiver communication
- concurrent request handling
- gRPC for sender-to-broker publishing and broker-to-receiver delivery in Lab 2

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

## Lab 1 Demos

```bash
python scripts/run_demo.py
python scripts/run_socket_demo.py
```

The socket demo opens a terminal menu where you choose TCP or UDP, choose one publisher or
`send all messages`, choose exact receiver targets, and then choose whether nobody disconnects,
exact participants disconnect, or 30-50% of the selected receivers disconnect randomly.

## Lab 2 gRPC Demo

```bash
python -m pip install -r requirements.txt
python scripts/run_rpc_demo.py
python scripts/run_rpc_demo.py --store :memory: --receiver billing-consumer --ack-timeout 2
```

The demo endpoints bind to loopback. The sender calls `Publish` and receives a confirmation
after the broker commits to SQLite. Each receiver registers its topic subscriptions and a callback
address reachable from the broker. Background workers call the receiver's `Deliver` RPC over
a channel reused for that receiver. The callback returns ACK or NACK. See the [Protocol Buffers
contract](contracts/order_rpc.proto) and the [gRPC architecture decision](docs/adr/0002-grpc-callbacks.md).

The callback ACK deadline defaults to 5 seconds and is configurable via `--ack-timeout` or
`GrpcBrokerServer(ack_timeout=...)`. `DEADLINE_EXCEEDED` schedules a delivery retry and keeps
the receiver subscribed. `UNAVAILABLE` removes that receiver's registration. A running receiver
refreshes its subscriptions every second by default and restores them after a broker restart at
the same address. Use `GrpcReceiver(refresh_interval=...)` to change the refresh interval.

Each matching consumer name receives one delivery per publication. Receivers with the same
name and topic share those deliveries in round-robin order. A retry can go to another member
of the same group. `--receiver NAME` selects a receiver in the demo and can be repeated.

The broker records each accepted message ID in SQLite in the same transaction as its deliveries.
Repeating an ID returns the original confirmation and delivery sequence, even after ACK or broker
restart. `GrpcSender` retries `UNAVAILABLE` and `DEADLINE_EXCEEDED` with exponential backoff and
the same ID. It makes up to three attempts by default.
On upgrade, older SQLite stores recover accepted IDs from the deliveries and DLQ entries they
still contain. Deduplication covers fully acknowledged publications from the point of upgrade onward.

## Run Tests

```bash
python -m unittest discover -s tests -p "test_*.py"
python -m unittest tests.integration.test_grpc_service
```

## Persistence and Delivery Jobs

Version: **1.1.0**, Git tag: **v1.1.0**.

`Broker()` saves its queue to `data/broker.sqlite3` using SQLite transactions and
`synchronous=FULL`. The local, TCP, UDP and gRPC demos use separate files under `data/`.
The socket demo also accepts `--store PATH`. Keep this file to recover after restarting.
Use one broker process per database file. SQLite uses Python's standard library.
Tests explicitly use `:memory:` or temporary database files.

Publishing commits one delivery per currently subscribed consumer name before returning `published`.
Four background workers started by each transport server drain the queue. Receiver code and network
ACK waits run outside the broker lock; a slow receiver does not hold that lock. Deliveries to the
same named consumer are serialized in publication order, including retries. Different consumers
can run concurrently. `dispatch_all()` remains available for the local synchronous demo;
`wait_idle()` lets demos and tests wait for live receivers' jobs without delaying publisher responses.

ACK removes that receiver's delivery from disk. NACK schedules a retry after 0.1, 0.2, ... seconds,
capped at 5 seconds; repeated processing failures move the delivery to the persistent DLQ.
On startup, in-flight deliveries become queued again because their ACK may have been lost.
Subscriptions live in memory. Re-registering with the **same consumer name and event type**
recovers pending deliveries. A TCP EOF or ACK timeout
removes the live subscription and retains its unacknowledged work for reconnection. Idle TCP
disconnects are detected as well. UDP and gRPC support graceful unsubscribe. A crashed UDP
receiver is removed after its next missing ACK. Future messages are routed to current subscribers.
When a named subscription has no active receivers, its queued deliveries expire into the DLQ
after one hour by default. Set `Broker(offline_ttl=...)` to change this limit in seconds.

When a topic has no subscribers, its messages remain stored until the first consumer name
subscribes to that topic. That group claims the backlog once, which bounds the old work created
when new subscribers join. Unassigned messages remain eligible for their first subscriber without
an offline TTL. `pending_count` includes unassigned and offline deliveries. `wait_idle()` waits for
live work. Call `server.stop()` and then `broker.close()` when shutting down.
For a file backup while stopped, copy the SQLite file; do not delete `data/` if recovery is needed.

## Delivery Guarantee

With **at-least-once delivery**, a callback can run more than once after a timeout or a lost ACK.
Demo consumers remember processed IDs in memory. Applications that need idempotency across
replicas or restarts must store those IDs with their business changes in shared persistent storage.

`at-most-once` would ACK before processing and risk message loss. This project chooses `at-least-once` because failed processing is retried and unresolved messages move to the DLQ.
