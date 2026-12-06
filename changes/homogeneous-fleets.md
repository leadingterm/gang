### Added

- The controller reports a fleet whose instance types differ in vCPU count, or whose smallest observed usable memory is below `[scaling] capacity_mismatch_percent` (default 90) of the largest, as 1 in the `gang.scheduler.fleet.capacity_mismatch{fleet, resource}` gauge.
  Such workers keep serving, and the minimum still sizes the fleet. The deployment module exposes the percentage as `gang_settings.scaling.capacity_mismatch_percent`.

### Changed

- Admission, and the refit of queued actions from new history, narrow an action's candidate fleets to those that may hold its learned memory (ADR-70): fleets whose observed usable memory holds it, plus fleets still sized by their estimate.
  A kill peak counts as needing more than the memory it was killed at. When no fleet may hold the demand, every candidate stays and the reservation is clamped at the largest usable ceiling: learned demand never refuses or fails an action.
- A change in a fleet's capacity, such as workers registering smaller than the estimate after a restart, refits the live actions matching that fleet from their history, so they place on the capacity now observed, at once, and rise again when capacity returns.
  Each refit starts from the admitted fleets, derived again from the current capacity, so a fleet dropped by an earlier refit returns when no fleet may hold the demand, and a fleet that grows to hold a client floor becomes admitted.
- Refits follow history down as well as up, resolved over the same history keys as admission: only an operation's own escalation floors its reservation, and escalation weighs every admitted fleet rather than the narrowed candidates.
- A pinned action is admitted to the fleets serving its rootfs now: a fleet starting or stopping to serve it refits the queued actions pinned to it, and the action waits or fails only while no admitted fleet serves its rootfs.
- The action listing reports a running action's attempt reservation, as the snapshot does.

### Upgrade notes

- Fleets are homogeneous (ADR-69): the deployment module's plan fails when the instance types of one fleet differ in vCPU count or memory, naming the fleet and each type's size.
  Split such a fleet into one fleet per size.
