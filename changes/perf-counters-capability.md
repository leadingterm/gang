### Added
- A probed `perf_counters` action capability. A fleet that declares
  `grants = ["perf_counters"]` accepts actions that set the platform property
  `perf_counters = "requested"` (for example `exec_properties = {"perf_counters":
  "requested"}`); only granting fleets accept those. Ordinary actions that request nothing can
  use a granting fleet too, so a later granting fleet takes overflow from earlier ones. Every
  worker of the fleet proves the grant at startup by opening an enabled user-space hardware
  instruction counter and requiring it to count; a worker whose node cannot, or whose counter
  counts nothing, stops with `CapabilityUnavailable` (fleet, capability, instance type, cause and
  a fix) before it registers.
- The deployment module's `fleets[].actions.grants` accepts `perf_counters` beside `network`.
- `[fleets.actions] grants` accepts several capabilities, and an action requesting several is
  admitted only to fleets granting all of them.

### Upgrade notes
- A fleet must not mix instance types with and without guest-visible hardware counters while it
  grants `perf_counters`; grant it on a dedicated fleet of counter-capable types. A worker that
  exits at startup is terminated as an orphan after `boot_grace` and replaced, so add the granting
  fleet only on instance types verified to expose the counters.
- v0.4.12 knows only the `network` grant and rejects a configuration or deployment module input
  that grants `perf_counters`. Remove the grant (and the fleet that carries it) before rolling
  back below v0.4.13, and add the fleet in a later deploy than the upgrade itself.
