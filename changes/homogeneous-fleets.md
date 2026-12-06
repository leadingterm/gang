### Added

- The controller reports a fleet whose instance types advertise different vCPU counts as 1 in the `gang.scheduler.fleet.capacity_mismatch{fleet}` gauge.
  Such workers keep serving, and the minimum still sizes the fleet.

### Upgrade notes

- Fleets are homogeneous (ADR-68): the deployment module's plan fails when the instance types of one fleet differ in vCPU count or memory, naming the fleet and each type's size.
  Split such a fleet into one fleet per size.
