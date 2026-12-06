### Fixed

- A blocked action that needs a drained worker now holds the worker that learned attempt
  durations project to free its resources first, instead of the least loaded one. On a
  saturated fleet it starts when the first suitable worker drains.
- Large blocked actions of one priority tier, those above `[actions.headroom] large_fraction` of
  a worker, can each hold their own worker, up to `[actions.headroom] max_holds_per_tier`, so
  they drain in parallel instead of each waiting for the previous one to start. Smaller actions
  keep one hold per tier. Gate actions may take the earliest-draining worker from a lower-tier
  hold.
- An attempt that runs past its learned duration no longer makes its worker look like it never
  drains, and a hung attempt no longer keeps looking a minute from done. A hold whose worker
  overruns its projected drain by `[actions.headroom] overdue_horizon` moves once to a worker
  that will drain sooner.
- Revocable backfill considers every held worker whose drain leaves room, not only the first.

### Changed

- `gang.scheduler.headroom.held_workers` counts every held worker in a fleet and tier, and
  `gang.scheduler.headroom.age` reports the oldest hold. `gang.scheduler.headroom.holds` adds the
  `repinned` result.

### Upgrade notes

- The new `[actions.headroom]` keys `overdue_horizon` (default `60s`), `large_fraction`
  (default `50`) and `max_holds_per_tier` (default `4`), and the deployment module's
  `gang_settings.headroom` object, must not be set until every controller and worker runs this
  version: older binaries reject the unknown keys.
