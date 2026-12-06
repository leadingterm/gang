### Added

- The controller reports a fleet whose instance types differ in vCPU count, or whose smallest observed usable memory is below `[scaling] capacity_mismatch_percent` (default 90) of the largest, as 1 in the `gang.scheduler.fleet.capacity_mismatch{fleet, resource}` gauge.
  Such workers keep serving, and the minimum still sizes the fleet. The deployment module exposes the percentage as `gang_settings.scaling.capacity_mismatch_percent`.

### Changed

- An action whose measured memory exceeds the observed usable memory of every candidate fleet is refused with `FAILED_PRECONDITION`, naming the action, its memory, the largest fleet and the fix, instead of being clamped onto a worker it does not fit and OOM-killed.
  A kill peak counts as needing more than the memory it was killed at. An action is refused only against observed fleet sizes, never against a configured estimate.
  Other actions, and queued actions refitted from new history, narrow their candidates to the fleets that hold their measured memory; a queued action that no fleet holds fails with the same error.

### Upgrade notes

- Fleets are homogeneous (ADR-69): the deployment module's plan fails when the instance types of one fleet differ in vCPU count or memory, naming the fleet and each type's size.
  Split such a fleet into one fleet per size.
