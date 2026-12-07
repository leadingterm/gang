### Fixed

- A blocked action that needs a drained worker now holds the worker that learned attempt
  durations project to free its resources first, instead of the least loaded one. On a
  saturated fleet it starts when the first suitable worker drains.
- Several blocked actions of one priority tier can each hold their own worker, up to the fleet's
  hold limit, so they drain in parallel instead of each waiting for the previous one to start;
  every aged action that cannot start takes its hold in the same scan. At the limit the hold
  slots are shared by the tier dispatch weights (Gate 10, Interactive 3, Background 1), so one
  tier cannot keep every slot while another has aged blocked work. A tier's holds within its
  share are never preempted; the slots it borrows beyond its share can be reclaimed.
  Gate actions may take the earliest-draining worker from a lower-tier hold beyond that tier's
  share, which moves aside.
- Holds are re-planned, oldest first, whenever capacity, workers or holds change: any hold moves to
  a worker where its action starts strictly sooner on firm ground, never onto a guess about a
  late attempt. Capacity that frees early goes to the older of two same-tier holds, and the
  younger takes the older's worker when it fits there. When the older action then starts, the
  younger takes its worker back before lower tiers can fill it.
- An attempt that runs past its learned duration no longer makes its worker look like it never
  drains, and a hung attempt no longer keeps looking a minute from done. Within
  `[actions.headroom] overdue_horizon` past its mean it counts as due now, and a hold whose worker
  overruns its projected drain moves to a worker that will drain sooner. An attempt without
  duration history counts as running until its deadline. Each scheduling pass projects a worker's
  releases once, whatever the number of held actions.
- Revocable backfill considers every held worker whose drain leaves room, not only the first.
- When a refit changes a held action's reservation, its backfill shadow is projected again and
  the revocable leases on its worker end by the new one; fills leased for the larger reservation
  no longer push that shadow later.

### Changed

- `gang.scheduler.headroom.held_workers` counts every held worker in a fleet and tier, and
  `gang.scheduler.headroom.age` reports the oldest hold. `gang.scheduler.headroom.holds` adds the
  `repinned` and `compressed` results.

### Upgrade notes

- The new `[actions.headroom] overdue_horizon` key (default `60s`) and the deployment module's
  `gang_settings.headroom` object must not be set until every controller and worker runs this
  version: older binaries reject the unknown key.
