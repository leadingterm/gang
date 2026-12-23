### Changed

- A `ByteStream.Write` that carries the whole blob in its first message (`write_offset` 0 with `finish_write`) makes one write to the store and touches no upload session. A blob the controller already knows it holds is answered without any request to S3. With S3, a new 200-byte blob took about 150 ms on the controller; it now needs one `PutObject`.
- Such a write no longer fails with `ABORTED` ("upload prefix advanced") when a resumable upload of the same name has staged bytes. It leaves that prefix to expire with its session instead of removing it. A whole write whose data is only part of the blob is `INVALID_ARGUMENT` in that case too, as it already was without a staged prefix.

### Upgrade notes

- A whole-blob `ByteStream.Write` no longer answers `ABORTED` ("upload prefix advanced"): a client that retried or reported that answer for such a write no longer sees it, and every other error is unchanged. A rollback to v0.4.14 restores it.
