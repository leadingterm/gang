### Changed

- The derived sibling CPU index shares `[actions] history_memory_budget` with exact resource history. `[actions.history_siblings]` controls its byte and cohort ceilings, target counts, and percentile cap. The persisted history format is unchanged.
- Set `history_memory_budget` to at least `1MiB` if you previously configured a smaller value. Do not add `[actions.history_siblings]` until all controllers and workers are upgraded: older binaries reject the table.
