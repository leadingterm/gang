# ADR-70: Learned demand never refuses admission

## Status

Accepted.

## Context

Learned memory history above a fleet's usable capacity used to be clamped onto any candidate, including fleets known to be too small. Refusing such actions instead was proposed, but history is keyed coarsely: a target-less action learns under its mnemonic, so one 127 GiB TestRunner kill against 122.5 GiB workers would refuse every target-less TestRunner action for the seven-day history window. Borg and Autopilot never refuse a task on learned usage; they size it and let enforcement and retries correct the estimate.

## Decision

- Learned memory demand, whether from the histogram or a kill floor, never refuses admission and never fails a queued action.
- An action's candidates are the fleets admitted for its declared properties that may hold the demand: fleets whose observed usable memory per instance holds it, plus fleets still sized by an estimate, which may be low. A demand set by a kill peak is a lower bound and fits only strictly below the usable memory.
- When no admitted fleet may hold the demand, every admitted fleet stays a candidate and the reservation is fitted at the largest candidate's usable ceiling, with whole-worker CPU at physical capacity.
- New history refits the queued actions of its family. A capacity change refits every live operation admitted to a changed fleet, from its history. Each refit starts again from the admitted fleets, so it widens the candidates as well as narrowing them.
- Only declared client properties and floors refuse, with `INVALID_ARGUMENT`. An operation ends through its own kill at the ceiling, by the escalation rules.

## Consequences

An action family that outgrew every fleet runs at the largest ceiling, so it either succeeds there or ends on its own kill. A success at the ceiling then releases the kill floor (#217). Narrowing still keeps such actions off fleets that are too small to hold them. Operators see oversized families through kills and escalation failures, not admission errors.

## Rejected alternatives

- Refusing on learned demand: one outlier on a coarse key denies a whole family for the history window, and history cannot recover without a successful run.
- Refusing only against observed fleet sizes: the outlier problem remains once workers register.
- Clamping without narrowing: places demand on fleets known not to hold it.
