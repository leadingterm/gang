### Added

- `InputFetchStats` and the controller's "worker input hydration finished" log line carry `dir_cache_hits`, `dir_disk_hits`, `dir_relayed`, and `dir_s3` in v0.4.18, breaking down completed input directory resolutions by tier (`DirectoryCache`, local `DiskCas` / coalesced local reuse, controller relay, and direct slow store including overtaken reads).

### Changed

- `tree_levels` and `tree_wait_micros` on `InputFetchStats` and the controller's "worker input hydration finished" log line count only input directory levels where at least one directory missed local `DiskCas` in v0.4.18; levels served entirely from `DirectoryCache` or local `DiskCas` keep both at zero. In v0.4.17, levels served from local `DiskCas` were counted.

### Upgrade notes

- `InputFetchStats` (worker protocol) adds `dir_cache_hits`, `dir_disk_hits`, `dir_relayed`, and `dir_s3` (fields 11–14, optional in proto3) in v0.4.18. A v0.4.17 controller ignores them from a v0.4.18 worker, and a v0.4.18 controller decodes them as 0 from a v0.4.17 worker.
