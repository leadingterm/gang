### Changed

- The controller now accounts for a worker's CPU in use as the sum of its running attempts (each counted at its five-sample mean from the worker's `attempt_cpu` report, falling back to its expected use when unmeasured or omitted, and `max(expected, measured)` when starved) plus five-sample unattributed host CPU (`host - pool - set-aside core`), dropping ended attempts immediately instead of waiting for pool decay (ADR-74).
- Worker CPU saturation is judged on the latest one-second sample with hysteresis, and worker decline reasons (`cpu_pressure`, `disk_shortage`, `draining`) are now logged as `reason` on `requeued` events.
- Mixed-version controllers and workers stay compatible across one release: older workers omitting `attempt_cpu` count as `max(pool_use, sum(expected_use))`, and newer workers still populate the legacy `WorkerLoad` fields.

### Removed

- Removed `[actions.cpu] decay_window` and the matching `gang_settings.cpu.decay_window` deployment module field.

### Upgrade notes

- `[actions.cpu] decay_window` is removed; remove `decay_window` from `[actions.cpu]` in `gang.toml` / `extra_config_toml` before upgrading because raw TOML configuration fails closed on unknown keys, and remove `decay_window` from `gang_settings.cpu` in Terraform callers for cleanliness.
- `[actions.cpu] headroom_percent` stays 15% by default; deployments that set `headroom_percent = 5` against the old decayed estimate should remove that override before upgrading so the new per-attempt sum does not over-admit bursts.
