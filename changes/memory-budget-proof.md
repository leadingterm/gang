### Fixed

- The controller now proves at start that its declared memory budgets fit the memory limit its cgroup gives it, and refuses to start when they do not. It sums the transport, in-flight blob, history, retained-operation and plugin budgets (the S3 cache declares its small-blob cache, a new multipart upload buffer budget and its existence cache) plus the new `[server] unbudgeted_memory_reserve` (default `1536MiB`, measured on the production controller), and reads the limit from `/proc/self/cgroup`. `gang.memory.declared` and `gang.memory.limit` report the sum and the limit. An unreadable or inconsistent cgroup state is an error on Linux, not "no limit".
- Part buffers of S3 multipart uploads are now bounded by `[cache.s3.tuning] multipart_buffer_bytes` (default `256MiB`); uploads wait for the budget instead of holding about 55 MiB each without limit.
- The worker's action-pool available memory and the cgroup controller's effective memory now share the controller's limit walk: the limit is the smaller of `memory.max` and `memory.high`, so a finite `memory.high` counts even when `memory.max` is absent (before, such a pool reported no limit).
- The deployment module rejects at plan time a controller host whose task memory is below the declared budgets and the reserve.

### Upgrade notes

- The new startup refusal applies to every deployment. With every default the declared sum is 3529 MiB and with the reserve 5065 MiB; the production task of 6848 MiB fits. A controller task below that, such as a 4 GiB host, now refuses to start with the size to provide; raise the task memory or lower `[server.http2] transport_memory_budget`, `[server] max_inflight_blob_bytes` or the S3 budgets.
- A process whose memory controller is off, or that has no limit, is not checked.
