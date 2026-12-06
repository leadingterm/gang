### Fixed

- Learn an action's CPU from the load its attempts spend most of their time at instead of their peak, so a test that bursts to a whole host for a few seconds no longer reserves one. Each attempt now reports the `[actions.cpu] window_quantile` quantile (default 95) of its trailing-window mean CPU burn, replacing the maximum; `ResourceUsage` field 7 is renamed `window_quantile_cpu_millicores`. Bursts above the learned reservation use the reclaimed-CPU path.
