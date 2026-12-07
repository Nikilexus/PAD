# Lab 1 Runbook

## Demo

```bash
python scripts/run_demo.py
```

Expected output contains:

- five `PUBLISH` entries (one per configured publisher)
- `DELIVER` and `ACK` for each matching subscriber
- the same `correlation_id` on entries for the same published message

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

1. **Scenario.** The consumer process exits after committing the order effect and before
   the broker receives ACK. The test runs broker and consumer in the same child process,
   so the restart also exercises broker recovery of an in-flight delivery.
2. **Setup.** The test creates separate SQLite files for the broker and consumer, starts a
   `billing-consumer` subscription to `order.created`, and publishes order `ORD-1` with
   correlation ID `corr-crash`. The broker writes JSONL to a third file.
3. **Fault injection.** The child runs the normal consumer handler and calls
   `os._exit(42)` immediately after that handler commits, before returning control to the broker.
4. **Expected result.** Before restart, the broker row is `inflight`, the consumer store
   contains one committed effect, and the log contains no ACK. After restart with the same
   stores and subscription, attempt 2 acknowledges the message and the effect count stays at one.
5. **Reproduction.** Run this from the lab directory. The test prints the parsed JSONL
   records and the verified counts.

   ```bash
   python -m unittest -v tests.integration.test_durable_broker.DurableBrokerTest.test_crash_after_committed_effect_before_ack
   ```

6. **Observed evidence.** For message `83867d09-d785-493b-b454-8e4994fe96f2` the child
   returned code `42`. Both databases were inspected before restart. The broker row was
   `inflight`, and `order_effects` contained the matching message ID and `ORD-1`. The
   JSONL file held these records for that same message and correlation ID.

   | Phase | Action | Attempt | Consumer |
   | --- | --- | --- | --- |
   | Before restart | `PUBLISH` | 0 | — |
   | Before restart | `DELIVER` | 1 | `billing-consumer` |
   | After restart | `DELIVER` | 2 | `billing-consumer` |
   | After restart | `ACK` | 2 | `billing-consumer` |

7. **Acceptance.** The test reopened both stores and passed with `order_effects=1`,
   `pending=0`, and `dlq=0`. The matching message ID across both attempts and the single
   effect row confirm that redelivery succeeded without repeating the effect.

For ordinary processing failures, `FailingBeforeAckConsumer` exercises `NACK`, exponential
`RETRY`, and eventual `ACK` or durable `DLQ`. See `tests/failure/test_retry_dlq.py`.

## Recovery and verification

The demos keep separate broker and consumer SQLite files under `data/`. Restart the same demo
with both files and the same receiver names to resume unacknowledged work. The socket demo accepts
`--store data/my-demo.sqlite3` to select a backup file. An in-flight delivery is retried after
restart, so a duplicate is possible when the last ACK was lost.

`tests/integration/test_durable_broker.py` covers pending fan-out recovery, abrupt process exit
inside a delivery, persistent DLQ/attempts/sequence, concurrent publishing, FIFO and retry delays.
`tests/integration/test_async_delivery.py` covers publisher completion before ACK on TCP/UDP/RPC,
TCP silence and partial-frame deadlines, healthy receiver progress, idle disconnect detection,
UDP crash removal and reconnect delivery. No third-party dependencies are required.

The corrected release is recorded in `VERSION` and the annotated Git tag `lab1-v1.1`.
