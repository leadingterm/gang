### Fixed

- CPU is learned only from attempts that exit on their own, as memory and disk measurements already are: a killed, cancelled or deadline-stopped attempt's truncated CPU no longer shapes its key's reservation. A key whose CPU no natural exit has measured takes sibling CPU, then the cold-start default, instead of reserving nothing, and a key whose natural exits measured almost no CPU reserves the new `[actions.cpu] min_reservation_millicores` (default 25) instead of zero.

### Upgrade notes

- `[actions.cpu] min_reservation_millicores` and `window_quantile` are new keys, and older binaries reject unknown keys: set them, directly or through the deployment module's `gang_settings.cpu`, only once every controller and worker runs this release. Their defaults (25 and 95) need no configuration change.
