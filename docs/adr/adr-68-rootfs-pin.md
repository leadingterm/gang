# ADR-68: Pin the worker rootfs in the action key

## Status

Accepted for v0.4.11. Supersedes the request-identity part of [ADR-61](adr-61-action-rootfs.md).

## Context

Actions run `/bin/bash`, tar, gzip and the other tools of the worker rootfs, but nothing in the REAPI action key named that rootfs. A release that changed a tool still served results produced by the old one. Since v0.3.4 only the server-owned `[actions] environment` version separated the cache, and a person had to remember to bump it. Google's remote build pins the container image digest in the platform properties, which is part of every action.

## Decision

- The rootfs content digest is the exact, optional platform property `gang_action_environment`. Clients pin it; being in the `Command`, it is in the action digest and every cache key.
- Admission matches the pin against fleet identities; dispatch matches it against each worker's reported identity. A pinned action never runs on another rootfs.
- Clients get the digest from one owner: the server (`GET /v1/server`, rendered by `gang setup`) or, in this repository, the lock `infra/nixos/action-rootfs/identity`, which the rootfs build and a Nix check prove current.
- Requests without the pin stay valid and keep their action keys, so the previous release's clients work through the upgrade.

## Consequences

- A rootfs change gives pinned clients a cold cache by construction, and security rebuilds that do not change the pinned inputs keep it warm. The v0.4.11 digest is unchanged, so only newly pinned clients start cold once.
- Old workers keep serving unpinned work during a rollout and take no pinned work.
- Unpinned clients are not protected; `gang doctor` flags them, and a later release makes the pin mandatory.

## Rejected alternatives

- Namespace the action cache by the controller's digest: during a rollout a worker on the old rootfs would store its results under the new namespace.
- Make the pin mandatory now: the upgrade qualification requires the previous release's clients to keep working.
- Make workers on another rootfs incompatible: they could no longer serve the unpinned clients of the mixed-version window.
- Keep the manual `[actions] environment` bump as the only separation: it is what failed.
