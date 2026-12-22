### Added
- Every replacement cordon now writes a `drainStarted` audit event with a `cause`: `VERSION_SKEW` for a rollout, `SPOT_INTERRUPTION` or `REBALANCE_RECOMMENDATION` when the worker reports the provider signal, `RETIREMENT` when it reports its own retirement, and `BACKFILL_FENCE` when a speculative fill misses its cleanup deadline. A `terminated` event with cause `DRAIN_FINISHED` has a `drainStarted` before it unless the instance's last worker disconnected before the controller observed the cordon. A new leadership term does not repeat a recorded drain start.

### Upgrade notes
- The new causes are stored in the decision detail (`reason=<cause>`), never in the `cause` column, so a rollback to the previous release reads the audit log without error; it reports these drains without a cause.
- A rollout cordon's audit row is now written when the controller observes the cordon, one pass after it is applied, and no longer by the swap step itself.
