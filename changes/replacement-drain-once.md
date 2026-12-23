### Fixed
- A replacement cordon could be audited with a second `drainStarted` row for one launch, because the instance's launch time moved between passes and the audit took the moved time for a new launch. The instance id now identifies the launch, and the launch time is no longer invented (see the fix to the launch time reported for a group member).
