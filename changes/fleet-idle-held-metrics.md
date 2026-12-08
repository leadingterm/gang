### Added

- Per-fleet idle and held capacity gauges (`gang.scheduler.cpu.idle`, `gang.scheduler.memory.idle`, `gang.scheduler.workers.idle`, labeled by `fleet` and `kind` = `free` | `held` | `draining`) sampled every 10 s alongside `gang.scheduler.cpu.*`, separating genuinely free capacity from capacity held for a headroom drain or worker drain.
