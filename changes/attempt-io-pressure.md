### Added

- Workers report per-attempt cumulative `io.pressure` PSI stall time (`ResourceUsage.io_pressure`, absent when PSI is unavailable, never fabricated as zero), and `attempt_ended` logs `io_pressure_ms` (when measured) beside `cpu_pressure_ms`, so a slow action's time can be split into on-CPU, waiting for CPU, waiting for I/O and the rest. It is a measurement: nothing schedules or kills on it. The field is optional in both directions: an older worker sends none, and an older controller ignores it.
