### Added

- Add opt-in Zstandard compression at rest for S3 CAS objects (`[cache.s3] compression = "none" | "zstd"`, default `"none"`, and Terraform `storage.cache_compression`) while keeping the same `cas/{hex}-{size}` key layout so existing uncompressed caches remain 100% readable with zero extra `HeadObject` or full `GetObject` requests.

### Fixed

- Derive the host-mode controller ECS task CPU quota and hard memory limit from the EC2 instance type's capacity minus host and kernel overhead (`2048` CPU / `6848 MiB` on `t4g.large` instead of hardcoded `512` / `1536 MiB`), and fail deployment verification if any running controller task's CPU quota or effective memory hard limit falls below 80% of its host's registered ECS capacity.
- Stop transient multi-core CPU bursts from latching high per-action reservations: compute inflight CPU from cumulative average after a 10-second warm-up, let completed lifetime-average CPU history take precedence over inflight bounds, stop ratcheting running or queued sibling CPU reservations upward on inflight reports, and refit queued siblings coherently on completion while preserving explicit CPU and memory floors.
- Mount cached `TreeCache` input directories via per-action writable `overlayfs` on Linux (`0755` lower directories, read-only CAS-hardlinked files, per-action writable `upper` masked under `<attempt>`, and kernel-private `work` in a protected per-attempt side channel) so actions can write beside cached inputs without mutating shared CAS or cache trees.
- Automatically rotate running workers when only the launch-template configuration generation changes, surging healthy replacement capacity before draining stale instances while keeping scale-in and restart recovery deterministic.
- Pass `GANG_RELEASE_TAG` to `verify-deployment.sh` so commit-pinned `deploy.yml` runs with an explicit `release_tag` verify the expected version cleanly.
