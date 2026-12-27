### Fixed

- `gang doctor` now expands a leading `%workspace%` token in `--credential_helper` paths before executing the helper and reporting failures, so workspace-relative helpers resolve cleanly.
- `gang doctor` now warns instead of failing when explicit execution platforms (`--platforms` or `--extra_execution_platforms`) are configured without rc-level `GANG_ACTION_ENVIRONMENT` / `gang_action_environment` pins, while still failing if any configured rc pin is stale or if no explicit platforms are set.
