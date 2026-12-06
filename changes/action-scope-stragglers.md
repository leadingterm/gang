### Changed

- Wait up to `[limits.cgroup] removal_timeout` (default `10s`) for a killed action scope to empty before collecting outputs, then read stdout and stderr. A process that outlives `cgroup.kill` but exits within the bound, such as a PostgreSQL postmaster tearing down shared memory, no longer fails the attempt. It is logged with a bounded task sample and counted in `gang.worker.action.stragglers_killed`. A scope still populated at the bound remains a retryable `UNAVAILABLE`.

### Removed

- Remove `[limits.cgroup] completion_drain_timeout`; `removal_timeout` bounds the wait. Delete the key from configuration, which rejects unknown keys.

### Added

- `[worker.vfs] helper_reap_grace` (default `150ms`) is the wait for a wrapper group or mount supervisor to exit before deferred retirement. It formerly shared `completion_drain_timeout`.
