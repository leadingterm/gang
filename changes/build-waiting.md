### Added

- Every build in `GET /v1/state`, `GET /v1/builds` and `GET /v1/builds/{build}` carries `waiting: {queued, running}`: the distinct queued and running actions the build has a client stream attached to, the ones it submitted and the ones it joined. A build waiting for capacity reads `queued > 0` and `running == 0`, so a consumer can tell a gate that waits from one that hangs. The counts cover every action the scheduler holds, not only the listed rows, and they come from the same actions sample as `actions` in a state frame. `waiting` is absent, meaning unknown, when the server cannot vouch for it: no sample yet, the latest scheduler read failed, the sample is older than `staleAfter`, or the dashboard is not mounted. A build without a count has `waiting: {0, 0}` only when it was last active `client_action_timeout` before the sample (the scheduler keeps an action for a client that comes back with `WaitExecution`) and, after a controller takes over, `server.stop_timeout` has passed (a stream attached to the controller it replaced is not visible to the new one). `gang_wire::State::build_status` is the rule a client applies, as described under "What a build waits on" in `docs/API.md`.
- A build that waits is active: it keeps its row in `State.builds` past the recent window, reads `ACTIVE` while it only waits, and the store evicts it after the idle builds when it holds `max_live`.

### Removed

- `actions.running[].waiters`, `actions.running[].waitersTruncated` and `gang_wire::Actions::executing` (with `Executing`) are removed in favour of `waiting` on the build. They were added in v0.4.13 and no consumer had adopted them. `[dashboard] max_listed_waiters` is removed with them.

### Upgrade notes

- v0.4.15 does not start on a `gang.toml` that sets `[dashboard] max_listed_waiters` (unknown keys are rejected). Remove the key before upgrading; a `gang.toml` without it also starts on v0.4.14 and v0.4.13, so the edit can be made first and a rollback needs no further edit.
- A client that reads `actions.running[].waiters` (v0.4.13 and v0.4.14) finds no `waiters` on a v0.4.15 server and answers unknown for every build while an action runs, never not executing. Read `builds[].waiting` instead. After a rollback to v0.4.14 a client that reads only `waiting` finds none on that server and must treat it as unknown.
- For `server.stop_timeout` (41 minutes by default) after a controller takes over, a build that does not wait has no `waiting`: its streams can remain on the controller it replaced. A build that waits has its counts at once. At any time a build without a count and active within `client_action_timeout` has none either.
