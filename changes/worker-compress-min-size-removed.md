### Removed

- Remove `[worker] compress_min_size`. No code has read it since the native engine replaced NativeLink in v0.4.0, so it never changed what a worker uploads. `[worker]` rejects unknown keys, so a `gang.toml` that still sets it now fails to parse: delete the key.
