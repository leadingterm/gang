### Added

- `gang.worker.read.duration` (histogram, seconds) times every read of a small blob a direct worker makes, by `result`: `served`, `overtaken`, `missed` and `failed` as in `gang.worker.relay.reads`, and `direct` for a read from S3 that the controller was not asked about (every relay slot taken, or the attempt's 64 asked blobs used). It runs from the start of the read until the caller has the blob's stream.
- The controller's "worker input hydration finished" log line carries `tree_levels` and `tree_wait_micros`: how many levels of the input directory tree the attempt had to fetch blobs for, and how long it waited for them. A level is read after the one above it, so the time per level shows whether depth or the reads themselves make up the fetch time. They are in the worker's `InputFetchStats` message, not in the operation attribution API.

### Upgrade notes

- `InputFetchStats` (worker protocol) gains `tree_levels` and `tree_wait_micros` (fields 9 and 10, optional in proto3). A v0.4.16 controller ignores them from a v0.4.17 worker, and a v0.4.17 controller reads them as 0 from a v0.4.16 worker, so the two versions interoperate in either direction; the log line carries zeros until every worker is v0.4.17.
