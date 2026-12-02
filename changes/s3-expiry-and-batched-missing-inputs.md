### Changed

- Derive S3 object expiry directly from S3's `x-amz-expiration` header (`expiry-date`) on `PutObject`, `CompleteMultipartUpload`, `HeadObject`, and `GetObject` instead of duplicating bucket lifecycle rules in `[cache.s3.tuning].consider_expired_after`. Objects whose remaining S3 lifetime drops to or below `[cache.s3.tuning].min_remaining_lifetime` (default `12h`) are treated as missing across CAS existence checks, small-blob caches, reads, and ActionCache lookups, and writes whose S3 expiration is already within `min_remaining_lifetime` fail closed.

### Removed

- Remove `[cache.s3.tuning].consider_expired_after` (and `ExpiryAge`).

### Fixed

- Report all missing input-file blobs (up to the REAPI 1024-digest cap) from worker staging in a single `FAILED_PRECONDITION` response instead of stopping at the first missing blob, and batch controller existence-cache invalidations under a single generation fence.
