### Removed

- `[execution] input_links` is gone; the key is now rejected as unknown, and the `deployment` module no longer renders it or accepts `gang_settings.input_links`. Writable inputs have used private inodes since v0.4.10, and v0.4.10 is the oldest supported predecessor.

### Upgrade notes

- Remove `input_links = "break"` from any shared Gang configuration, including `gang_extra` text and a caller's `gang_settings`, in the same change that deploys v0.4.11. Controllers and workers of v0.4.11 refuse to start while the key is present.
