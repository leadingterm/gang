# ADR-70: Learned demand never refuses admission

## Status

Accepted; partly amended by ADR-71, which replaces kill floors with one sample per operation.

## Context

Learned memory history above a fleet's usable capacity used to be clamped onto any candidate, including fleets known to be too small. Refusing such actions instead was proposed, but history is keyed coarsely: a target-less action learns under its mnemonic, so one 127 GiB TestRunner kill against 122.5 GiB workers would refuse every target-less TestRunner action for the seven-day history window. Borg and Autopilot never refuse a task on learned usage; they size it and let enforcement and retries correct the estimate.

## Decision

- Learned memory demand, kill samples included (ADR-71), never refuses admission and never fails a queued action.
- An action is admitted to the fleets whose declared properties match its own, that serve its rootfs pin now and whose current ceilings hold its client floors. Its candidates are the admitted fleets that may hold the demand: fleets whose observed usable memory per instance holds it, plus fleets still sized by an estimate, which may be low. A kill's sample sits 1 KiB above the peak it reached, so usable memory equal to that peak does not hold it.
- When no admitted fleet may hold the demand, every admitted fleet stays a candidate and the reservation is fitted at the largest candidate's usable ceiling, with whole-worker CPU at physical capacity.
- A refit fits what the history asks for, as admission does, so a reservation rises and falls with history and capacity. Only the operation's own escalation floors it, never an earlier fit, and an escalated operation prefers the admitted fleets that hold its escalation. Escalation weighs every admitted fleet, never the candidates learned demand narrowed.
- Every change to a family's history refits its live operations, and a fleet starting or stopping to serve a rootfs refits the queued actions pinned to it. A pinned action waits or fails only while no admitted fleet serves its rootfs, never because learned demand narrowed it to fleets that do not. A capacity change refits every live operation matching a changed fleet, deriving its admitted fleets again. Each refit starts from the admitted fleets, so it widens the candidates as well as narrowing them, and the fleets it changes are rescanned at once.
- Only declared client properties and floors refuse, with `INVALID_ARGUMENT`. An operation ends through its own kill at the ceiling, by the escalation rules.

## Consequences

An action family that outgrew every fleet runs at the largest ceiling, so it either succeeds there or ends on its own kill. Its kill is one sample of its operation, which ages out with the history window (ADR-71). Narrowing still keeps such actions off fleets that are too small to hold them. Operators see oversized families through kills and escalation failures, not admission errors.

## Rejected alternatives

- Refusing on learned demand: one outlier on a coarse key denies a whole family for the history window, and history cannot recover without a successful run.
- Refusing only against observed fleet sizes: the outlier problem remains once workers register.
- Clamping without narrowing: places demand on fleets known not to hold it.
