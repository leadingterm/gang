### Added

- `GET /v1/state` and the state stream list on every running action the builds that wait on it (`actions.running[].waiters`, `builds/{id}`). An action that a later submitter joined (Gang deduplicates in-flight work) names every build that submitted, joined or re-attached to it with `WaitExecution`, and a build leaves the list when its last stream detaches. The field is always present on a running row, an empty array when nobody waits, so a row without it comes from a server that does not report waiters (v0.4.12 and older). `waitersTruncated` counts the builds left out by the new `[dashboard] max_listed_waiters` (default 16, no upper bound: the state grows linearly with it). The fields are additive; older clients ignore them. A client that decides whether a build has an executing action reads them as described under "Running actions and the builds that wait on them" in `docs/API.md`: a build no row names is *unknown*, not *absent*, when `actions.truncated.running > 0`, a row has `waitersTruncated > 0`, a running row has no `waiters`, or the sample is stale.

### Changed

- The scheduler counts an operation's watchers per build, so the watcher count and the set of waiting builds cannot disagree. `WaitExecution` carries its caller's build when the request has metadata.
- An action stays in `actions.running` until its worker reports it completed, so it is listed while its process has exited and its outputs are uploading. A worker's own `running` count stops when the process exits, so the number of running actions in the state, and on the dashboard, can exceed the sum of the workers' `running` by the actions that are uploading.

### Upgrade notes

- v0.4.12 does not start on a `gang.toml` that sets `[dashboard] max_listed_waiters` (unknown keys are rejected). Remove the key before rolling back to v0.4.12.
- A v0.4.12 controller sends no `waiters`. A consumer of `actions.running[].waiters` must treat a row without it as unknown, which `gang_wire::Actions::executing` does.
