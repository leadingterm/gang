# ADR-73: Reserve learned CPU from lifetime average plus headroom

## Status

Accepted.

## Context

In v0.4.11 an attempt contributed the larger of its lifetime average CPU (`cpu_time / wall_time`) and the 95th percentile (`[actions.cpu] window_quantile`) of its 10 s trailing window means (`sustained_window`), aggregated across attempts at p50 plus 20% headroom. For bursty compile and test shards whose bursts last 5–20% of runtime (~12–14 cores) over a 1–3 core baseline (mean ~3.3 cores), a p95 window quantile lands on the burst edge and reserves ~10–12.4 cores per shard—limiting a 15-core worker to one shard at a time and turning a 50-shard suite into serial waves with ~269 s median queue wait while fleet CPU sits below 60%.

CPU is compressible and already protected per attempt by `cgroup` v2 `cpu.weight` (`tier * max(1, ceil(reservation / 1000))`, tier weights `1000 / 100 / 20`). Reserving the burst idles the fleet without improving small-action latency.

However, because `cpu.weight` is relative across tiers (`5×` Interactive over Background, `10×` Gate over Interactive, `50×` Gate over Background), a lower-tier attempt sharing a saturated worker with higher-tier work can be pushed below its own reservation share `r` (`share ≈ r / (1 + (rho - 1) * phi)`). Under raw `cpu_time / wall_time`, sustained higher-tier saturation (`q -> 1`) breaks the same-tier restoring force (`h = 1.20 > 1`) and drives the lower-tier reservation into a downward feedback spiral toward `min_reservation_millicores`.

## Decision

- **One CPU estimator for every action:** each attempt that exits on its own contributes its lifetime average (`cpu_time_ns * 1000 / wall_time_ns`), aggregated across attempts at `[actions] cpu_reservation_percentile` (default 50), plus `[actions] reservation_headroom_percent` (default 20), floored at `[actions.cpu] min_reservation_millicores` (default 25).
- **Delete the window-quantile machinery:** remove `[actions.cpu] sustained_window` and `window_quantile`, remove `CpuWindow` and the worker's `CpuHist` consumer, replace in-flight CPU estimates with the running lifetime mean (`cpu_time / elapsed`) gated on a minimum span of `5 * [actions.cpu] sample_interval` and `!is_currently_starved()`, and retire `ResourceUsage` field 7 (`reserved 7`).
- **One cumulative cross-tier stability guard (`cpu_starved`, field 9):** `gang_scheduler::CpuStarvationMonitor` classifies a sampling interval as externally starved when all four hold over aligned `(start, end)` intervals:
  1. Worker saturation: `total_millicores * 100 >= physical * saturate_utilization_percent` (default 85%), where `total_millicores = max(pool_matched, sum_same_span_attempts)`.
  2. Meaningful attempt stall: `attempt_psi_percent >= max(saturate_psi_percent, 25%)`. Flooring at 25% stays above normal 10–15% wake-up scheduling latency on a saturated host so a legitimately shrinking action (e.g. 8 cores stepping down to 2 cores) does not lock at its old reservation.
  3. Material reservation shortfall: letting `effective_reserved = min(reserved, physical)` and `margin = max(effective_reserved / 10, 1)`, `attempt_millicores <= effective_reserved - margin` (tolerating sequential `cpu.stat` read-order skew and balanced CFS jitter).
  4. Co-resident crowding: `total_millicores - attempt_millicores >= (physical - effective_reserved) + margin` (avoiding false trips on solo whole-worker / memory-promoted attempts where `reserved >= physical`).

  The worker sets `ResourceUsage.cpu_starved = true` only once starved intervals cover at least `CPU_STARVATION_TIME_PERCENT = 15%` of the attempt's sampled lifetime (just under the `1 / 1.20 = 16.7%` depression absorbed by 20% headroom), so a 1 s startup blip never discards a run. On natural exit, the scheduler keeps `cpu_time` for observability and learns memory and disk peaks as usual, and skips CPU learning only when `cpu_starved && lifetime_average < assigned_cpu_millicores`—never suppressing upward learning—while incrementing `gang.scheduler.cpu.starved_samples`.

## Consequences

- Bursty shards pack by expected usage (~3 per 15-core worker instead of 1), cutting simulated suite makespan by 37% (365 s to 229 s) and median queue wait from 112 s to 14 s while keeping small-action p95 CPU slowdown at 1.00×.
- In closed-loop cross-tier simulations (`Bg+Int`, `Bg+Gate`, `Int+Gate`, fixed and Gang tier-reclaim, plus step-down `8c -> 2c` and step-up `2c -> 6.8c` under `+12%` saturated-host wake-up PSI noise), the cumulative monitor eliminates downward spirals (`3,062–3,715m` steady reservations vs `567–1,060m` collapse under raw mean) and tracks step-downs cleanly (`1,777–1,894m` vs `2,026m` target, 60–81% sample retention).
- Co-bursting shards can slow by up to ~1.25–1.45× at p95; in 3 hours of production controller logs (112,591 completed operations; 18,967 with explicit timeouts), only 7 / 18,967 (0.037%, all in the 60 s `TestRunner` class) exceeded `timeout / 1.45` and 0 / 93,624 exceeded `default_timeout / 1.45`.
- Wire compatibility is preserved in both directions across N-1 rollouts: v0.4.12 controllers ignore retired field 7 from v0.4.11 workers and treat absent `cpu_starved` as `false`; v0.4.11 controllers read field 1 `cpu_time` from v0.4.12 workers and ignore unknown field 9 (`cpu_pressure` occupies field 8).
- Stored CPU samples from v0.4.11 are dropped on upgrade while preserving memory and disk history by bumping only `ResourceGenerations::CURRENT.cpu` (`4 -> 5`) in the per-dimension v6 history format (`5/4/4`).
- **Known measurement boundaries:**
  - *Short attempts (`< 2 * sample_interval`, < 2 s by default):* attempts that finish before two CPU samples exist have no observed sampling interval for `CpuStarvationMonitor` and rely on their final `cpu_time / wall_time`; their contribution is bounded by their short runtime and small-action scheduling.
  - *Non-pool host CPU:* `total_millicores` is bounded by the action pool cgroup (`pool_matched`) and same-span attempt sum (`sum_same_span`), so CPU burned strictly outside the action pool (e.g. host kernel/system daemons) is not attributed to co-residents unless the pool cgroup covers the host root.

## Rejected alternatives

- **Single-tick starvation latch (`cpu_starved = true` on any 1 s interval):** vulnerable to 1 s startup/burst blips discarding long runs, 1 m read-order skew on balanced saturated hosts, solo whole-worker (`reserved >= physical`) false trips, and permanent step-down lock-in under 10–15% saturated-host wake-up PSI.
- **Lower `window_quantile` (e.g. q50):** matches mean throughput in simulation but retains the trailing window ring, per-attempt `CpuHist`, proto field 7, and two configuration knobs for no benefit.
- **Pooled histogram / VPA p90:** reserves the burst edge for batch shards with 10%+ burst phases (equal to or worse than v0.4.11) and adds new telemetry.
- **Static overcommit ratio on top of peak reservations:** adds a second admission invariant and regresses interleaved small-action p95 CPU slowdown to 1.5–2.3×.
- **Dividing `cpu_time` by `wall_time - cpu.pressure some`:** `some` counts time when any runnable thread waits, so a multi-threaded action running alone on an idle worker or partially throttled (`1` thread running, `3` waiting) sees `some ≈ wall_time` and blows up.
