### Fixed

- CI keeps the Bazel repository archives and action results that cost the most to get again. Cache promotion used to evict
  every repository archive first, so each job refetched the Zig toolchains from ziglang.org (up to 489 s under throttling).
  It now evicts lowest value first: the jobs that used a unit, times the seconds losing it costs (the execution time Bazel
  records in each action result, or the download time of an archive), per compressed byte.
