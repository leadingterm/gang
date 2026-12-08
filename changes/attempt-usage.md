### Added

- The `attempt_ended` line of the operation log carries what the worker measured for the attempt (peak memory, mean CPU, sustained-window CPU quantile, wall time, OOM kills) next to the reservation the attempt was assigned, so measured against reserved CPU and memory is one line per attempt. Fields the worker did not measure are absent.
