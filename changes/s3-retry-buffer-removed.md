### Removed

- Remove `[cache.s3.tuning] retry_buffer_per_request`. It was a NativeLink setting that no code has read since the native engine replaced it in v0.4.0, so it never bounded anything. `[cache.s3.tuning]` rejects unknown keys, so a `gang.toml` that still sets it now fails to parse: delete the key.
