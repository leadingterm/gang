### Fixed

- Reserve worker fast CAS space before downloading and share one verified fetch among concurrent readers, including when the cache is too full to retain the object.
- Stage writable action inputs as private files, without exposing shared CAS inodes.
