### Added

- Add an in-memory controller small-blob fast tier and warm S3 existence snapshots (`[cache.s3.tuning] existence_snapshot`, periodic background persistence, and startup restore) to reduce S3 round trips and cold-controller cache latency.
- Pipeline CAS `BatchUpdateBlobs`, `BatchReadBlobs`, and `GetTree` storage I/O for higher throughput under concurrent build traffic.
