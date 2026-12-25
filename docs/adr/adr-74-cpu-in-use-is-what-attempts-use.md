# ADR-74: Admit CPU by what the running attempts use

## Status

Accepted. Builds on ADR-73, which sizes a reservation; this decides what a worker's CPU in use is.

## Context

Through v0.4.17 the controller read a worker's CPU in use from a smoothed pool figure that rose to any sample and decayed over `decay_window`, and charged each dispatched reservation in full until a sample covered it. Median actions run 0.7 s, samples are taken every second and reach the controller every two, so an ended attempt stayed in the figure for seconds and a new one counted in full. On 25 Dec 2026 (v0.4.16, `decay_window` 10 s) the fleet burned 60% EC2 CPU with 1,000–1,900 actions queued and held workers idle.

## Decision

- Sum the attempts the controller knows are running on a worker. Each counts the mean its worker measured over its last five samples, listed in the load report; until then, or when omitted, it counts its expected use (history percentile without reservation headroom, or its reservation if unmeasured). A starved attempt counts the larger of the two.
- A guaranteed attempt counts `max(reservation, measured)` in every tier; a lower tier's elastic attempt counts until measured and then not.
- Add host CPU belonging to no attempt: host use less the action pool and less the set-aside daemon core, averaged over five samples.
- An attempt leaves the sum when it ends. Reports carry no sequence numbers; controller takeover needs nothing from the prior leader.
- Fit actions by expected use (guaranteed by whole reservation). `[actions.cpu] headroom_percent` stays 15% by default (prod ran 5% against the old decayed figure).
- Judge saturation on the latest one-second sample; delete `decay_window`.
- Legacy workers omitting `attempt_cpu` count `max(pool_use, sum(expected_use))`. Newer workers still fill the old fields for one release.

## Consequences

- Replayed at `STEP_MS=20` with `read_cpu_host()` active (210–480 mc unattributed, modelled host sharing CPU by weight, ~+4 pp model offset at 83–85% CPU), `hr=15%` beats v0.4.16 (`decay=10s`, `hr=5%`) by +7.5 to +12.9 pp on windows a–e (74.1/75.0/71.6/79.2/79.9 vs 61.7/62.3/58.7/69.6/72.4%) and beats v0.4.17 (`decay=3s`, `hr=5%`) on all five a–e (+4.18 pp mean: 74.1/75.0/71.6/79.2/79.9 vs 69.1/68.8/65.5/77.2/78.3%).
- In the pre-review seven-window sweep a–g, `hr=15%` beat v0.4.17 on both EC2 CPU (+1.71 pp mean) and small-action p95 slowdown (1.092 vs 1.117). On the two unbundled v0.4.17 windows f,g (83.1/85.0% recorded), it dropped EC2 CPU slightly (83.0/86.5 vs 87.2/89.6% replayed) while cutting small_p95 (1.069/1.062 vs 1.137/1.183) and declines by 37% (1,602 vs 2,556/hr).
- `hr=20%` was rejected: it trailed v0.4.17 by −7.0 pp on f,g and −2.0/−3.6 pp on d,e. Prod can tune `headroom_percent` in config without a release.
- Worker `CpuPressure` declines remain as the one-second-old local safety valve; decline reason is now logged on `requeued`.

## Rejected alternatives

- **Raising `headroom_percent` default to 20%:** under-admits on d,e,f,g vs v0.4.17 without eliminating declines.
- **Shorter `decay_window`:** 3 s leaves the dispatch charge intact and spikes small_p95 and declines on f,g.
- **Lifetime mean per attempt:** a long attempt that turns busy stays undercounted for minutes.
- **Reports on attempt start/end:** the controller already knows both.
