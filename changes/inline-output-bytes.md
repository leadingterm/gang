### Added

- `GetActionResult` and `Execute` (a cache hit, and the completed result of the execution) now fill the output bytes a client asks for into the same answer: the output files named in `inline_output_files` (`OutputFile.contents`) and, with `inline_stdout` and `inline_stderr`, `stdout_raw` and `stderr_raw`. Bazel asks for the `.d` and `.jdeps` files of C++ and Java actions this way, and a client that asked for stdout or stderr no longer makes a second round trip to read them. The controller reads the bytes from its small-blob cache, or from S3 when they are not there, only for blobs up to `[cache.s3.tuning] small_blob_max_bytes` (256 KiB by default; `"0B"` disables inlining), only while the answer stays below the message size limit, and only when the in-flight blob budget (`[server] max_inflight_blob_bytes`) has room. A hint is never an error and never waits long: what cannot be read within 100 ms is left out of the answer, which still carries its digest, so the client reads the bytes as before. New metrics: `gang.action_cache.inline` (counter, by `result`: `filled`, `too_large`, `no_room`, `unreadable`, `late`) and `gang.action_cache.inline.wait` (histogram, seconds).

### Changed

- The bytes in `contents`, `stdout_raw` and `stderr_raw` of a stored action result are no longer served where the result has a digest for them: what a client wrote there is not checked by anything. Bytes without a digest (a `stdout_raw` of a result that has no `stdout_digest`) still read as stored.

### Upgrade notes

- Inlined output bytes need no setting and no client change: a client that does not ask for them gets the same answers as from v0.4.16 (apart from the stored bytes described under Changed), and one that asks gets them from v0.4.17 where v0.4.16 ignored the request. A rollback to v0.4.16 stops the inlining and serves the stored `contents`, `stdout_raw` and `stderr_raw` of an action result again.
- Setting `[cache.s3.tuning] small_blob_max_bytes` or `small_blob_cache_bytes` to `"0B"` turns inlining off (there is no switch for inlining alone), and it also stops the controller from caching and relaying small blobs. The bytes are read from the controller's memory and S3 within the `[server] max_inflight_blob_bytes` budget, so a busy cache-hit workload raises the controller's blob traffic.
