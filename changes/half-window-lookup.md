### Changed

- Memory and disk reservations learned from history now drop an entry's older half-window when a half-window has passed since its last sample, at the next dispatch, as they already did after every restart; CPU and durations always did. An entry idle for two half-windows reserves its cold-start values again instead of its old peaks.
