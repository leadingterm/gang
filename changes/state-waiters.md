### Added

- `GET /v1/state` and the state stream list on every running action the builds that wait on it (`actions.running[].waiters`, `builds/{id}`). An action that a later submitter joined (Gang deduplicates in-flight work) names every build that submitted, joined or re-attached to it with `WaitExecution`, and a build leaves the list when its last stream detaches. `waitersTruncated` counts the builds left out by the new `[dashboard] max_listed_waiters` (default 16). The field is additive; older clients ignore it. A client that decides whether a build has an executing action reads it as described under "Running actions and the builds that wait on them" in `docs/API.md`: a missing build is *unknown*, not *absent*, when `actions.truncated.running > 0`, a row has `waitersTruncated > 0` or the sample is stale.

### Changed

- The scheduler counts an operation's watchers per build, so the watcher count and the set of waiting builds cannot disagree. `WaitExecution` carries its caller's build when the request has metadata.
