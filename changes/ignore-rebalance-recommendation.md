### Fixed
- A rebalance recommendation no longer cordons or terminates a worker. Between 11:07 and 12:07 UTC on 2026-12-22 AWS sold 9 x86 machines and the controller terminated 7 of them 40-77 s after launch on a recommendation alone, although a recommendation gave no usable lead time before any interruption we saw (65 of 67 had none first) and an interruption cost only 27 retried attempts over those 67 machines. The worker stops polling for it and the controller ignores it from an earlier worker; the two-minute Spot interruption notice is unchanged.

### Upgrade notes
- Audit rows that v0.4.13 recorded with cause `REBALANCE_RECOMMENDATION` still read; no new ones are written.
- Workers of earlier releases keep reporting the recommendation until they are replaced. The new controller ignores it, so the fix does not wait for the workers. A machine v0.4.13 had already cordoned for a recommendation is still drained: its worker refuses new work, so a reconnecting worker that reports the confirmed recommendation is cordoned as retiring.
- `EVACUATION_REASON_REBALANCE_RECOMMENDATION` stays in `worker.proto` as deprecated.
