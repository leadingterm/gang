### Fixed

- A memory or disk kill no longer pins its key's reservation. An operation now contributes one memory and one disk sample to its history: a kill records the peak it reached plus 1 KiB when that peak exceeded the reservation (the reservation plus 1 KiB when no peak was measured, and nothing when the peak stayed within the reservation, as for a stop); a later attempt of the same operation raises that sample and never lowers it; and the sample ages out with the history window like any other. An escalation chain therefore counts once, one kill cannot outweigh a busy key's p95, and kill floors, their releases and learning ceilings are gone (ADR-71). Cancelled and deadline-stopped attempts teach no memory or disk. A key whose memory or disk nothing has measured reserves that dimension's cold-start default instead of nothing.
- The action result's `ActionUsage` now reports the peak memory the scheduler learns, the attempt's largest sampled working set, instead of the scope's `memory.peak`, which counts reclaimable page cache.

### Upgrade notes

- Resource history snapshots move to format v5, without kill floors. A controller discards older snapshots on upgrade, and an older controller discards v5 snapshots on rollback, so learned resource history starts cold both ways; duration history is kept. The resource generation 4 reset of the CPU window quantile change ships in the same release, so upgrading resets resource history once, not twice.
