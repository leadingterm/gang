# ADR-67: Negotiate retirement with N−1 workers

## Status

Accepted for v0.4.10. Its legacy drain path was removed in v0.4.11 ([#136](https://github.com/leadingterm/gang/issues/136)) once the N−1 pin advanced to v0.4.10, whose workers all negotiate retirement. The negotiation and the acknowledgment requirement stand.

## Context

v0.4.9 workers support reversible drain but cannot acknowledge irreversible retirement. A controller had to retire those workers during a rolling upgrade without requiring independently staged controller and worker image changes.

## Decision

- Negotiate retirement additively at registration. Require an irreversible acknowledgment from capable workers as in [ADR-65](adr-65-fleet-retirement.md).
- v0.4.10 only: by release-coordinator decision, a bound worker that did not negotiate could retire after `SetDraining(true)` and a full settle interval with no assigned or running work. The controller authorized only its exact session version, and the lifecycle record and the retirement metric carried the path (`legacy`).
- v0.4.11 removes that path. A session that did not negotiate retirement may still serve (`worker.v1` stays additive), but the controller never approves its retirement, counts it in `gang.control.worker.retirement_unsupported`, and a drain of it stalls visibly. `[server.worker_lifecycle] legacy_settle` no longer exists.
- Records v0.4.10 committed with `cause = "legacy"` resume as acknowledged retirements, so no journal entry is stranded.

## Consequences

Skipping v0.4.10 when upgrading from v0.4.9 is unsupported: v0.4.9 workers keep serving but the new controller cannot remove them; replace them out of band. The mixed-version window no longer has an unacknowledged-retirement exception, so a lost attempt can no longer come from a legacy retirement.

## Rejected Alternatives

- Stage controller and AMI changes separately: requires two deployment inputs and manual ordering to achieve what protocol negotiation handles directly.
- Require acknowledgments from every worker in v0.4.10: indefinitely strands existing workers that cannot send them.
- Keep the legacy path for a further release: its only consumer was v0.4.9, which is outside the N−1 window.
