### Fixed
- A rebalance recommendation no longer cordons or terminates a worker. On 2026-12-22, with almost no x86 Spot capacity, the controller gave up machines on a recommendation alone: the fleet stood at 8 of 12 with over 800 actions queued and every replacement launch failing. The worker stops polling for the recommendation, and the controller ignores it from an earlier worker that still reports it. The two-minute Spot interruption notice is unchanged.

Why ignoring is right, measured on 2026-12-20 to 2026-12-22: of 3.17M attempts, p50 ran 0.7 s, p99 43 s and 0.47% over 100 s. The 67 machines that got an interruption notice lost 27 attempts in all (11-25 s of work each, 433 s of compute), and every one completed on its retry. Of 60 machines that got a recommendation, only 2 later got a notice (5 s later); the 65 other interruptions had none first; and 23 were 60 s old or younger when recommended, so a replacement would likely be recommended itself.

### Upgrade notes
- Audit rows that v0.4.13 recorded with cause `REBALANCE_RECOMMENDATION` still read; no new ones are written.
- Workers of earlier releases keep reporting the recommendation until they are replaced. The new controller ignores it, so the fix does not wait for the workers.
- `EVACUATION_REASON_REBALANCE_RECOMMENDATION` stays in `worker.proto` as deprecated.
