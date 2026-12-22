### Changed

- A worker that cannot reach its controller waits at most one second between attempts, no longer up to `[worker] connect_timeout` (5 seconds by default), so a worker refused while a controller hand-off completes returns about a second after the successor is ready. The delay stays jittered. The cap is fixed and not configurable; `connect_timeout` still bounds a single attempt.
- A worker reports a failure to reach its controller (`worker dial failed`, `worker dial timed out`, `worker registration failed`, `worker registration timed out`) at once for the first failure of an outage and then at most once every 30 seconds, with the number of failures it held back in `held_back`, so a controller that is down for hours does not fill the worker log.
