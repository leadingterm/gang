### Changed

- Workers keep the local CAS directory lock, `DiskCas`, `TreeCache`, `DirectoryCache`, graveyard pool, scratch ledger, lazy-mount broker, and durable retirement state alive for the worker process lifetime instead of tearing them down and reopening them on certificate renewal. The temporary cache-lock handover wait from v0.4.11 is removed; a second live worker opening an already-locked cache directory is now refused immediately with a typed `CacheDirectoryLocked` error and remediation `Fix` line.
