### Changed

- The end-to-end harness builds its sample workspace without a network. `e2e/sample/MODULE.bazel.lock` is the only list
  of the modules it fetches: the harness bundle carries a Bazel repository cache (`repository-cache`) that
  `bazel/module_cache` fills from that lock (registry files by their recorded hashes, then each module's archive,
  patches and overlay by the integrity in its `source.json`), and every build runs with `--lockfile_mode=error` and
  `--repository_cache`. A shard no longer downloads Bazel modules from GitHub and the Bazel Central Registry for each of
  its cold output roots, and a module added to the sample without refreshing its lock fails with Bazel's own message to
  run `bazel mod deps --lockfile_mode=update`.
