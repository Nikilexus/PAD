# ADR 0002 - gRPC Receiver Callbacks

## Status

Accepted

## Context

Lab 2 uses Protocol Buffers for publishing and for confirmed delivery. The broker accepts a
publication independently of the receiver's processing time. Each delivery needs its own
ACK or NACK, deadline and retry state.

## Decision

The receiver starts a gRPC server and calls `Subscribe` with its consumer name, registration ID,
topics and callback address. The broker persists deliveries to SQLite and calls `Deliver` on a
background worker with a per-call deadline. It reuses a channel for each registered receiver.
Each unary request carries one event and its response carries the processing result. This maps
directly to the broker's independent delivery attempts and gives gRPC control over each RPC deadline.

A subscription stream would let the receiver initiate the only connection, which simplifies
deployment through NAT and firewalls. It would require matching ACKs to events within a
long-lived bidirectional stream and defining how flow control and unacknowledged deliveries work
when the stream reconnects. The callback design fits the lab's existing worker and ACK model.

## Consequences

The broker must be able to reach each receiver's advertised host and port. Routing, firewalls and
NAT can prevent callbacks. The demo runs over insecure gRPC on loopback.

Subscription state lives in memory and is lost when the broker restarts. A running `GrpcReceiver`
periodically re-registers at the same broker address with a stable registration ID. Pending
deliveries and accepted publication IDs survive in SQLite. Pending deliveries resume when a
receiver with the same consumer name and topic registers. Timeout triggers a delivery retry.
`UNAVAILABLE` unregisters the callback. Pending deliveries for an offline group move to the DLQ
when its offline TTL expires.
