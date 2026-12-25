### Changed

- In v0.4.18, the controller accounts for a worker's CPU in use as the sum of its running attempts (each counted at its five-sample mean from the worker's `attempt_cpu` report, falling back to its expected use when unmeasured or omitted, and `max(expected, measured)` when starved) plus five-sample unattributed host CPU (`host - pool - set-aside core`), dropping ended attempts immediately (ADR-74). In v0.4.17, the controller read a smoothed pool figure that decayed over `decay_window` and charged each dispatched reservation until a sample covered it.
- Worker CPU saturation in v0.4.18 is judged on the latest one-second sample with hysteresis, and worker decline reasons (`cpu_pressure`, `disk_shortage`, `draining`) are logged as `reason` on `requeued` events.

### Removed

- Removed `[actions.cpu] decay_window` and the matching `gang_settings.cpu.decay_window` deployment module field in v0.4.18.

### Upgrade notes

- `[actions.cpu] decay_window` is removed in v0.4.18; remove `decay_window` from `[actions.cpu]` in `gang.toml` / `extra_config_toml` before upgrading because raw TOML configuration fails closed on unknown keys, and remove `decay_window` from `gang_settings.cpu` in Terraform callers.
- `[actions.cpu] headroom_percent` stays 15% by default in v0.4.18; deployments that lowered it against the v0.4.17 decayed estimate should remove that override before upgrading so the v0.4.18 per-attempt sum does not over-admit bursts.
- `WorkerLoad` (worker protocol) adds `attempt_cpu` (field 10) in v0.4.18 and still populates the v0.4.17 fields, so v0.4.17 and v0.4.18 controllers and workers interoperate across one release. A v0.4.18 controller counts a v0.4.17 worker (which omits `attempt_cpu`) as `max(pool_use, sum(expected_use))`, and a v0.4.17 controller ignores `attempt_cpu` from a v0.4.18 worker.
