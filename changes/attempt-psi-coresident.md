### Added

- Workers report per-attempt cumulative `cpu.pressure` PSI stall time (`ResourceUsage.cpu_pressure`, absent when PSI is unavailable, never fabricated as zero), and `attempt_ended` logs `cpu_pressure_ms` (when measured) alongside `coresident_attempts` (peak concurrent co-resident attempts on the same worker).
