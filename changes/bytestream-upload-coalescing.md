### Fixed

- Coalesce ByteStream upload checkpoints and commit small uploads directly, avoiding per-frame S3 staging and existence checks.
- Keep the final byte out of open upload checkpoints so Bazel can resume after a failed CAS publication without crashing its uploader.
