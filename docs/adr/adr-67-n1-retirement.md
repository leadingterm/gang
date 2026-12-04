# ADR-67: Negotiate retirement with N−1 workers

## Status

Accepted for v0.4.10; remove the legacy path in v0.4.11 ([#136](https://github.com/leadingterm/gang/issues/136)).

## Context

v0.4.9 workers support reversible drain but cannot acknowledge irreversible retirement. A controller must retire those workers during a rolling upgrade without requiring independently staged controller and worker image changes.

## Decision

- Negotiate retirement additively at registration. Require an irreversible acknowledgment from capable workers as in [ADR-65](adr-65-fleet-retirement.md).
- By release-coordinator decision, allow a bound legacy worker to retire after `SetDraining(true)` and a full settle interval with no assigned or running work. Authorize only its exact session version; reconnecting invalidates that approval.
- Distinguish acknowledgment and legacy retirements in the lifecycle record and metrics. Keep both paths subject to the same provider identity checks.

## Consequences

Legacy drain cannot guarantee irreversible no-new-work across the mixed-version window. Any lost attempt retries as `UNAVAILABLE`; this is an efficiency exception, not a change to result correctness. Remove the exception when the pinned N−1 worker supports retirement.

## Rejected Alternatives

- Stage controller and AMI changes separately: requires two deployment inputs and manual ordering to achieve what protocol negotiation handles directly.
- Require acknowledgments from every worker now: indefinitely strands existing workers that cannot send them.
