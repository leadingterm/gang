### Fixed

- Coalesce ByteStream upload checkpoints and commit small uploads without payload staging, avoiding per-frame S3 writes and existence checks. Retain a durable zero-offset session until successful publication and cleanup.
- Keep the final byte out of nonfinal upload checkpoints and normalize legacy full prefixes so Bazel can resume after a failed CAS publication. Reject stale offset-zero writers without deleting newer progress.
- Bound staging replay reads and account separately for replay memory and retained upload buffers. Abort stalled final-byte uploads so they release the shared byte budget.
