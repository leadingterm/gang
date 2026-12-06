### Fixed

- Pin the worker rootfs digest in every remote action key. `gang setup` and `gang bazelrc` render `gang_action_environment` and `GANG_ACTION_ENVIRONMENT`; a pinned action is admitted only to fleets with that rootfs and dispatched only to workers reporting it, so results produced by one rootfs are never served for another. In the Gang repository the digest comes from the checked-in lock `infra/nixos/action-rootfs/identity`, which a Nix check proves equal to the built rootfs, replacing the empty `@gang_env` compatibility repository.

### Upgrade notes

- Rerun `gang setup` in each workspace (`gang doctor` names the stale flags). Clients without the pin keep working and keep their cache, but are not protected from stale rootfs results.
- A pin naming a rootfs no fleet runs is refused with `INVALID_ARGUMENT`; after a release that changes the rootfs, rerun `gang setup` to take the new digest. The first builds after pinning run cold once.
