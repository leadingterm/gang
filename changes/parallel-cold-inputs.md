### Fixed
- Fetch cold read-only input trees with the configured download concurrency while sharing
  the hydrated tree across attempts on one worker.

### Added
- Log attempt input staging time and attributed local and remote CAS reads on the controller.
