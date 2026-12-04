### Changed

- Writable inputs always use private inodes; `gang exec` no longer scans for hard links. `[execution] input_links = "break"` is a deprecated no-op in v0.4.10. Keep it in the shared config until v0.4.9 workers are replaced; the deployment module still renders it. `"keep"` is rejected.
