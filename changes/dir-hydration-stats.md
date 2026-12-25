### Changed

- `tree_levels` and `tree_wait_micros` on `InputFetchStats` and the controller's "worker input hydration finished" log line now count only input directory levels where at least one directory missed local `DiskCas`. Levels served entirely from `DirectoryCache` or local `DiskCas` keep both at zero.

### Added

- `InputFetchStats` and the controller's "worker input hydration finished" log line carry `dir_cache_hits`, `dir_disk_hits`, `dir_relayed`, and `dir_s3`, breaking down completed input directory resolutions by tier (`DirectoryCache`, local `DiskCas` / coalesced local reuse, controller relay, and direct slow store including overtaken reads).

### Upgrade notes

- `InputFetchStats` (worker protocol) adds `dir_cache_hits`, `dir_disk_hits`, `dir_relayed`, and `dir_s3` (fields 11–14, optional in proto3). Older controllers ignore them from newer workers, and newer controllers decode them as 0 from older workers.
