### Changed

- The scheduler can use spare time on a held worker for revocable actions with enough exact-target duration history. Leases cannot extend the hold's projected drain, and successful results are kept if they race cancellation. Queued-action state reports placement reasons, and worker state shows the active hold and sampled CPU admission signals.
- Set the new `[actions.headroom]` options only after every controller and worker in the deployment runs this version.
