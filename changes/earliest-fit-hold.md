### Fixed

- A blocked action that needs a drained worker now holds the worker that learned attempt
  durations project to free its resources first, instead of the least loaded one. On a
  saturated fleet it starts when the first suitable worker drains.
- Several large blocked actions of one priority tier each hold their own worker, so they drain
  in parallel instead of each waiting for the previous one to start. Gate actions may take the
  earliest-draining worker from a lower-tier hold.
- An attempt that runs past its learned duration no longer makes its worker look like it never
  drains. A hold whose worker overruns its projected drain moves once to a worker that will
  drain sooner.

### Changed

- `gang.scheduler.headroom.held_workers` counts every held worker in a fleet and tier, and
  `gang.scheduler.headroom.age` reports the oldest hold. `gang.scheduler.headroom.holds` adds the
  `repinned` result.

### Upgrade notes

- The new `[actions.headroom] overdue_horizon` key (default `60s`) and the deployment module's
  `gang_settings.headroom` object must not be set until every controller and worker runs this
  version: older binaries reject the unknown key.
