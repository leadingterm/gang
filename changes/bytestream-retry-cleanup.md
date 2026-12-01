### Fixed

- Retry stale ByteStream resume offsets after a draining writer advances the staged prefix, preserving uploaded bytes for both identity and Zstd streams.
- Pipeline S3 upload-tree reclamation with bounded concurrency, continue reclaiming independent objects after failures, and keep cleanup off the RPC response path.
