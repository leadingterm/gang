### Added

- `gang.scheduler.scan.entries{segment,outcome}` counts the queued entries each dispatch scan segment evaluates, `placed` or `blocked`, so the controller CPU a scan spends on a large blocked backlog can be read from production instead of inferred.
