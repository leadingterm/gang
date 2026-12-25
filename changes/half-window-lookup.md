### Changed

- Memory, disk and CPU reservations learned from history now drop an entry's older half-window when a half-window has passed since its last sample, at the next dispatch, as they already did after every restart. In v0.4.16 only durations settled by time when an entry was looked up. An entry idle for two half-windows reserves its cold-start values again instead of its old peaks.

### Upgrade notes

- Learned memory, disk and CPU reservations of an entry idle for a half-window fall back toward their cold-start values sooner in v0.4.17 than in v0.4.16, with no setting to turn it off. A rollback to v0.4.16 restores the old timing.
