### Changed

- Learned resource history (memory, CPU and disk) now weights each retained sample by recency (`2^(-age / history_half_life)`) instead of treating every sample in `history_window` equally, so a workload that steps up or down converges within a day instead of waiting out the retention window. `[actions] history_half_life` defaults to `24h` (positive whole hours, with `history_window` at most 31 `history_half_life`s); retention remains `history_window`, and the OpenTofu deployment module exposes `gang_settings.history_half_life`.
- Resource history snapshots now carry independent per-dimension sampler generations (`cpu`, `memory`, `disk`), so a future sampler change in one dimension clears only that dimension on restore while keeping the other dimensions.

### Upgrade notes

- Resource history snapshots move to format v6 under the same per-key record identifiers (no dual write). Upgrading from v0.4.11 decodes and migrates existing v5 records in place without discarding learned history. Rolling back from v0.4.12 to v0.4.11 skips v6 records (preserving them in the store), so learned resource history starts cold on the rolled-back controller while duration history is kept.
