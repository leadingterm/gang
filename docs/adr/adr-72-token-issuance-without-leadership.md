# ADR-72: Any controller issues tokens

## Status

Accepted. Narrows ADR-59's refusal of fresh services on a controller that does not hold leadership; its routing, election and fence are unchanged.

## Context

A planned handover refuses every fresh public request on the yielding controller until the load balancer moves clients to the new leader. The balancer needs `threshold × interval` (two checks, 5 s apart) to do so, the floor of ALB and NLB health checks, so the gap is about 10 s and cannot be shortened (ADR-59). Measured in the rolling-upgrade scenario: lease takeover about 1 s, client promotion about 10.2 s, and a cold `gang get` that met the gap needed 6.77 s (gang#237). Bazel kills a credential helper at 10 s, so any gap near that fails builds through the helper. Token issuance needs nothing only the leader owns: the principal registry is shared and read consistently, one signer key serves the deployment, and every write it makes is a compare-and-set.

## Decision

- The route table marks `POST /v1/session:authenticate` `leader_independent`, and the public gate admits such a route on a controller that does not admit leadership-scoped work. Every other route, the worker listener and all gRPC keep the not-started refusal.
- Issuance reads the principal registry on every request, with no cache, so a revocation is refused by every controller at once.
- Election, the lease, the fence and the durable schema do not change.

## Consequences

A handover from this release on never refuses token issuance, so a cold `gang get` is served by the yielding controller until it exits, which is the drain, at most `stop_timeout`. Upgrading from a release without this change still sees the old gap, since the yielding controller then runs the old gate. The per-process rate limiter, the global bucket included, allows one burst per reachable controller. A draining or passive controller on an older configuration also keeps issuing for a provider that a rollout removed (#239).

## Rejected alternatives

- **Document the bound and close:** the ~10 s gap is the load balancer's health window, not a lease bound, and cannot be shortened, so every handover would fail cold helpers that land in it.
- **A routable standby, or forwarding to the leader:** ADR-59 superseded standby services; it routes fresh traffic to a controller that cannot admit it.
- **A longer helper deadline:** Bazel's 10 s helper timeout caps it, and a gap of 10 s or more still fails.
