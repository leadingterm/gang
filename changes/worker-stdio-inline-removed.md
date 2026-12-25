### Removed

- The worker's `inline_stdio_max_bytes` upload setting, which nothing set (default 0): a worker always uploads stdout and stderr and records their digests. It was a field of the worker's upload configuration, not a configuration key, so no file or environment variable changes and no setting needs removing before an upgrade.
