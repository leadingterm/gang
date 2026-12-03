### Fixed

- Give the worker sole ownership of live-worker attempt cgroup cleanup. A separate guardian reclaims that worker's pool only after the worker dies.
