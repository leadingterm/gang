### Fixed

- Pin the worker rootfs digest in every remote action key. `gang setup` and `gang bazelrc` render `gang_action_environment` and `GANG_ACTION_ENVIRONMENT`; a pinned action is admitted only to fleets with that rootfs and dispatched only to workers reporting it, so results produced by one rootfs are never served for another. The pin always comes from the server a build targets; `@gang_env` exposes it from `GANG_ACTION_ENVIRONMENT`, replacing the empty compatibility repository. A Nix check proves the digest is deterministic and changes with any tool of either architecture.

### Upgrade notes

- Rerun `gang setup` in each workspace (`gang doctor` names the stale flags). Clients without the pin keep working and keep their cache, but are not protected from stale rootfs results. The v0.4.10 monorepo label `gang_action_environment=identity-roots-v1` keeps working as no pin in this release only.
- A pin naming a rootfs no fleet serves is refused with `FAILED_PRECONDITION` and a hint naming `gang setup`; the old identity stays served while an old-generation worker is connected. The first builds after pinning run cold once.
