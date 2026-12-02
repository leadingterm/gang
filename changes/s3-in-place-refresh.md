### Fixed

- Refresh expiring S3 CAS and ActionCache objects in place instead of requiring client uploads. Concurrent refreshes of the same key coalesce, and `[cache.s3.tuning].refresh_concurrency` bounds concurrent copies (default `32`). Failed refreshes and legacy whole objects above the 5 GiB single-copy limit still fall back to a cache miss.
