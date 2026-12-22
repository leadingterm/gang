### Fixed

- CI keeps the Bazel repository archives and action results that cost the most to get again. Cache promotion used to evict
  every repository archive first, so each job refetched the Zig toolchains from ziglang.org (up to 489 s under throttling).
  It now evicts whole units, lowest value first: an action result with its blobs, or an archive, ranked by the jobs that
  used it times the seconds losing it costs (the execution time Bazel records in the result, or the download time of an
  archive) per compressed byte.
