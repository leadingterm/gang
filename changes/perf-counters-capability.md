### Added
- A probed `perf_counters` action capability. A fleet that declares
  `grants = ["perf_counters"]` runs actions that set the platform property
  `perf_counters = "requested"` (for example `exec_properties = {"perf_counters":
  "requested"}`) and nothing else. Every worker of the fleet proves the grant at startup by
  opening an unprivileged user-space hardware instruction counter; a worker whose node cannot
  stops with `CapabilityUnavailable` (fleet, capability, instance type, kernel error and a fix)
  before it registers.
- The deployment module's `fleets[].actions.grants` accepts `perf_counters` beside `network`.
- `[fleets.actions] grants` accepts several capabilities, and an action requesting several is
  admitted only to fleets granting all of them.

### Upgrade notes
- A fleet must not mix instance types with and without virtual hardware counters while it grants
  `perf_counters`; grant it on a dedicated fleet of counter-capable types. A worker that exits at
  startup is terminated as an orphan after `boot_grace` and replaced, so deploy the granting
  fleet only on instance types verified to expose the counters.
