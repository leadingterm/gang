### Fixed

- Tag the ECS controller task definition with `GangControllerImageDigest` and allow `publish-controller-image.sh` to read that reviewed tag when a `gang.toml` configuration generation change makes `container_definitions` unknown at plan time.
