### Added

- `WorkerCacheService/ResolveInputTree` (mounted on the controller's shared worker listener, leader and follower replicas) serves cache-only, lockstep Merkle-diff input directory spines directly from the controller's in-memory `SmallBlobCache` with zero S3 fallback and zero additional declared memory, reserving response bytes from `InflightBlobBudget` via non-blocking `try_acquire`.
- Workers track up to 4 recent input root digests (last root for `(target, mnemonic)` plus most recent global roots) and, when `Registered.tree_resolve_max_bytes > 0`, prefetch uncached input trees with one `ResolveInputTree` RPC hedged at `RELAY_HEDGE_DELAY` (`10 ms`) before falling back seamlessly to the existing BFS loop. Accepted blobs are verified by SHA-256 and reachability from `root_digest`, counted in `ReadStats` (`tree_levels`, `tree_wait`, `dir_relayed`, `relayed_blobs`, `relayed_bytes`), and observed via the `gang.worker.relay.tree_resolves` counter (`served`, `partial`, `empty`, `failed`, `overtaken`).

### Upgrade notes

- `Registered.tree_resolve_max_bytes` (worker protocol field 5, `uint32`) and `WorkerCacheService/ResolveInputTree` are additive and mixed-version safe. A v0.4.18 worker ignores `tree_resolve_max_bytes` from a v0.4.19 controller and never calls `ResolveInputTree`; a v0.4.19 worker sees `tree_resolve_max_bytes == 0` from a v0.4.18 controller, skips `ResolveInputTree`, and runs existing BFS + Relay.
