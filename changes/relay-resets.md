### Fixed

- A worker no longer resets the stream of a relayed read that S3 answered first. A controller that was slow to accept streams counted those resets against HTTP/2's rapid-reset limit of 20 and closed the relay connection with `detected excessive load generating behavior`, failing every relayed read in flight. The read now keeps its slot until the controller answers (or 5 s pass), so a stalled controller fills the worker's 16 slots and the worker stops asking it.
- `gang.worker.relay.reads` is now a counter that exports each interval's reads by `result`. In v0.4.15 it was exported as a running total marked as a gauge, so CloudWatch's Sum added the total again every interval.

### Upgrade notes

- Alarms and dashboards on `gang.worker.relay.reads` should use Sum over the period, not the maximum or last value: in v0.4.16 the series holds per-interval counts, where v0.4.15 exported a running total. A rollback to v0.4.15 restores the running total, so an alarm written for one version reads wrong on the other; workers of both versions during a rolling upgrade export both meanings until the last worker has restarted.
