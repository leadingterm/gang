# ADR-70: Refuse actions whose measured memory no fleet holds

## Status

Accepted.

## Context

Learned memory history above a fleet's usable capacity was clamped to that capacity with the fleet's whole CPU. An action family measured to need more than any worker has was then placed and OOM-killed, taking neighbours' memory pressure with it, and escalation could only end it after the kill. A hand-written capacity estimate can be low, and a kill peak only bounds the demand from below.

## Decision

- Admission compares the action family's measured memory demand, before reservation headroom, with the usable memory per instance of each candidate fleet. A demand set by a kill peak fits only strictly below it.
- Candidates narrow to the fleets that hold the demand. When none does, the action is refused with `FAILED_PRECONDITION`, naming the family, its demand, the largest candidate fleet and its usable memory, and the fix: raise that fleet's instance size or reduce the action's memory.
- Only observed fleet sizes refuse: when no candidate holds the demand and one is still sized by its configured estimate, the candidates stay and the reservation clamps as before.
- A queued action refitted from new history narrows the same way, and fails with the same error when no fleet holds it.

## Consequences

Headroom overshoot of a demand that fits, and policy ceilings below physical capacity, still clamp, with whole-worker CPU at physical capacity. Memory kills of admitted actions still escalate and terminate as before (SPECIFICATION §3.2). A family refused this way is admitted again once its history expires or a larger fleet is observed.

## Rejected alternatives

- Clamp and let escalation end it: certain to OOM-kill, and charges neighbours for a demand already known.
- Route to a larger fleet outside the admitted candidates: learning must never expand the fleets a request admits.
- Refuse against estimates: a low estimate after a restart would refuse families that ran fine.
