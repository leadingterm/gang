### Changed

- Bazel fetches the Zig toolchain tarballs from mirror.bazel.build first and ziglang.org second (`bazel/downloader.cfg`,
  `--downloader_config`). The toolchain rules still pin each archive's sha256, so the bytes cannot change, and the
  repository cache still hits for archives already stored.
