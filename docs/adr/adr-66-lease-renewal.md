# ADR-66: Retry lease transaction conflicts within a renewal slot

## Status

Accepted.

## Context

DynamoDB can reject a lease renewal while the expiring-record transaction advances its sequence on the same item. A single missed renewal need not interrupt work, but consecutive misses eventually fence it.

## Decision

Keep the sequence and lease epoch on the same item. Retry a typed transaction conflict with bounded jitter within the same renewal slot and confirmed monotonic validity. Count exhausted slots and warn on a streak approaching lapse rather than warning on each transient conflict.

## Consequences

There is no schema migration. A v0.4.9 successor still changes the same item on takeover, so a delayed old-authority record transaction cannot commit against the successor's epoch.

## Rejected alternatives

- Condition-checking the lease item instead of updating it: the transaction still touches the item and can conflict with renewal.
- A separate epoch and sequence guard: an unchanged N-1 acquirer cannot invalidate it; a deferred record transaction could commit after a crash takeover.
