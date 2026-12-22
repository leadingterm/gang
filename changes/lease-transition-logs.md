### Added

- The controller logs each leadership transition once at INFO, with the lease `epoch`: `leader lease yield requested` (the holder sees a successor's request), `leader lease released`, `leader lease acquired` and `controller promoted to leader`. A handover can now be timed from the log alone.
