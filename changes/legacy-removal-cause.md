### Changed

- The worker lifecycle store no longer decodes a retirement record written by v0.4.10 with `cause = "legacy"`. Upgrade through v0.4.11 first, as supported: it resumes every such record to `Removed`. A remaining record is skipped and counted in `gang.control.worker.lifecycle_decode_failures`.
