# ADR-67: Negotiate retirement with N−1 workers

## Status

Accepted for v0.4.10. Its legacy drain path was removed in v0.4.11 ([#136](https://github.com/leadingterm/gang/issues/136)) once the N−1 pin advanced to v0.4.10, whose workers all negotiate retirement. The negotiation and the acknowledgment requirement stand; v0.4.11 adds refusal at admission.

## Context

v0.4.9 workers support reversible drain but cannot acknowledge irreversible retirement. A v0.4.10 controller had to retire them during a rolling upgrade without requiring independently staged controller and worker image changes. v0.4.11 raises the supported upgrade floor to N−1 = v0.4.10, so no supported worker lacks the capability.

## Decision

- Negotiate retirement additively at registration. Require an irreversible acknowledgment from capable workers as in [ADR-65](adr-65-fleet-retirement.md).
- v0.4.10 only: a bound worker that did not negotiate could retire after `SetDraining(true)` and a full settle interval with no assigned or running work. The lifecycle record and the retirement metric carried the path (`legacy`). v0.4.11 removes that path and `[server.worker_lifecycle] legacy_settle`.
- **A managed controller refuses, at `WorkerAdmission::admit`, a session that did not negotiate retirement** (`FAILED_PRECONDITION`, counted in `gang.control.worker.retirement_unsupported` beside `unbound_sessions`). Unmanaged deployments (local provisioner) are unchanged. Production workers always negotiate, so only releases below the floor are refused.
- Records v0.4.10 committed with `cause = "legacy"` decoded as `Acknowledged` (a serde alias) in v0.4.11 and ran to `Removed`, so no journal entry was stranded. v0.4.12 removes the alias ([#201](https://github.com/leadingterm/gang/issues/201)): a record with that cause no longer decodes and is skipped and counted in `gang.control.worker.lifecycle_decode_failures`.
- Supported upgrades are N−1 → N: a deployment on an older release upgrades through v0.4.10.
- v0.4.11 removes the NativeLink `ConnectWorker` bridge along with the floor. The controller no longer serves that service, so a NativeLink `ConnectWorker` call gets gRPC `UNIMPLEMENTED`; bridge sessions never negotiated retirement.

## Consequences

An unretirable session cannot exist in a managed fleet: it never holds a replacement cordon, a `max_cordons` slot or a protected instance, so no drain stalls on it. The cost is a refuse-and-replace loop if a launch template ever starts non-negotiating workers: the refused instance reports never-registered after the registration grace and is replaced, repeatedly. That is acceptable because it is loud (a counter and a warning per refusal), bounded by the ordinary launch limits, and the alternative is a protected instance that can never be removed.

## Rejected Alternatives

- Stage controller and AMI changes separately: requires two deployment inputs and manual ordering to achieve what protocol negotiation handles directly.
- Require acknowledgments from every worker in v0.4.10: indefinitely strands existing workers that cannot send them.
- Keep the legacy path for a further release: its only consumers were sessions below the supported floor.
- Admit non-negotiating sessions and never retire them: leaves a drained, protected instance forever and holds a cordon slot; the stall is detectable but not resolvable by the controller.
