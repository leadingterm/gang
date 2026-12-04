### Changed

- Remove `[execution] input_links` and the deployment module's `gang_settings.input_links`. Remove these keys before upgrading. Writable inputs always use private inodes; `gang exec` no longer scans for hard links.
