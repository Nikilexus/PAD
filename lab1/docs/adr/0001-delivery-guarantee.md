# ADR 0001 - Delivery Guarantee

## Status

Accepted

## Context

The lab requires observation of confirmed processing, retry and a dead-letter queue when a consumer fails locally before ACK.

## Decision

Use at-least-once delivery for each delivery the broker accepts and assigns to a receiver.

Publisher acceptance is returned after committing deliveries to SQLite. Background jobs deliver
to receivers and remove a delivery only after its ACK. Processing failures are retried with capped
exponential backoff; after `max_attempts`, the delivery moves to the persistent DLQ. Disconnected
receivers are unsubscribed and their unacknowledged deliveries stay queued for reconnection.
On restart, in-flight deliveries are requeued and receivers resubscribe with their stable names
and topics.

Use live subscriptions to choose recipients at publication time. The socket demo registers
the receivers selected for each run. Scoping fan-out to live subscriptions prevents a prior
run's receivers from being added to the current selection and avoids accumulating new work
for receivers that have left. Durable subscriptions would require explicit creation, removal
and retention policies for named subscriptions.

## Consequences

Once the broker has removed an offline subscription, subsequent publications with other
live subscribers create deliveries only for those live subscribers. Reconnecting restores
previously assigned, unacknowledged deliveries. A publication with zero live subscribers
is stored unassigned and goes to the first subscriber for the topic.

The broker may redeliver after losing an ACK. Each consumer commits its order effect and
deduplication key `(consumer, message_id)` in one SQLite row before acknowledging. On
redelivery, the existing row lets it return successfully without applying the effect again.
This atomicity covers the local SQLite effect. An external side effect would need its own
idempotency or transactional integration.

At-most-once delivery is simpler, but it can lose messages if ACK happens before processing.
