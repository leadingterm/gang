### Changed

- The scheduler can use spare time on a held worker for revocable, short learned actions without losing the head's reserved start window. Queued-action state reports placement reasons, and worker state shows the active hold and sampled CPU admission signals.
- Set the new `[actions.headroom]` options only after every controller and worker in the deployment runs this version.
