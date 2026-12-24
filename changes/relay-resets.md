### Fixed

- A worker no longer resets the stream of a relayed read that S3 answered first. A controller that was slow to accept streams counted those resets against HTTP/2's rapid-reset limit of 20 and closed the relay connection with `detected excessive load generating behavior`, failing every relayed read in flight. The read now keeps its slot until the controller answers (or 5 s pass), so a stalled controller fills the worker's 16 slots and the worker stops asking it.
- `gang.worker.relay.reads` is now a counter that exports each interval's reads by `result`. It was exported as a running total marked as a gauge, so CloudWatch's Sum added the total again every interval.

### Upgrade notes

- Alarms and dashboards on `gang.worker.relay.reads` should use Sum over the period, not the maximum or last value; the series now holds per-interval counts.
