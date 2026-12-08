### Changed

- Learned CPU reservations now use each attempt's lifetime average (`cpu_time / wall_time`) aggregated at `[actions] cpu_reservation_percentile` (default 50) plus `[actions] reservation_headroom_percent` (default 20), replacing the trailing-window quantile so bursty shards no longer reserve their burst peak. While a key is cold, a running attempt reports its running lifetime mean in flight once its sampled span reaches `5 * [actions.cpu] sample_interval` and it is not currently CPU-starved.
- Attempts whose reserved CPU share was denied by co-residents for at least 15% of their sampled lifetime on a saturated worker under CPU pressure report `cpu_starved`; the scheduler keeps `cpu_time` for observability, teaches memory and disk as usual, and skips CPU learning only when the lifetime average is below the assigned reservation (never suppressing upward learning, counted in `gang.scheduler.cpu.starved_samples`), preventing cross-tier downward reservation spirals under `cpu.weight` preemption (ADR-73).

### Removed

- Removed `[actions.cpu] sustained_window` and `[actions.cpu] window_quantile` (and the corresponding `gang_settings.cpu` deployment module fields), along with `ResourceUsage` field 7 (`reserved 7`).

### Upgrade notes

- Remove `sustained_window` and `window_quantile` from `[actions.cpu]` in `gang.toml` / `extra_config_toml` before upgrading—raw TOML configuration fails closed on unknown keys (removing both keys beforehand is safe on v0.4.11, which uses their defaults). For Terraform callers, removing `sustained_window` and `window_quantile` from `gang_settings.cpu` is recommended for cleanliness (Terraform `object(...)` coerces unused attributes silently rather than rejecting them).
- Mixed-version controllers and workers are wire-compatible across v0.4.11 and v0.4.12: retired field 7 from v0.4.11 workers is ignored, and v0.4.11 controllers ignore `cpu_starved` (field 9) and learn `cpu_time / wall_time` from v0.4.12 workers.
- Stored CPU history from v0.4.11 is dropped on upgrade while memory, disk, and duration history are preserved via per-dimension resource generations (`cpu = 5 / memory = 4 / disk = 4` in snapshot v6).
