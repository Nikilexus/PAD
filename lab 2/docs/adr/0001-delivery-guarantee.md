# ADR 0001 - Delivery Guarantee

## Status

Accepted

## Context

The lab requires observation of confirmed processing, retry and a dead-letter queue when a consumer fails locally before ACK.

## Decision

Use at-least-once delivery.

Publisher acceptance is returned after committing deliveries to SQLite. Background jobs deliver
to receivers and remove a delivery only after its ACK. Processing failures are retried with capped
exponential backoff; after `max_attempts`, the delivery moves to the persistent DLQ. Disconnected
receivers are unsubscribed and their unacknowledged deliveries stay queued for reconnection until
the offline TTL expires and moves them to the DLQ.
On restart, in-flight deliveries are requeued and receivers resubscribe with their stable names.

## Consequences

Messages can be delivered more than once, so consumers must be idempotent. This project stores
processed ids in memory per consumer instance. Durable application deduplication requires those
ids to be committed with the business changes in persistent consumer storage.

At-most-once delivery is simpler, but it can lose messages if ACK happens before processing.
