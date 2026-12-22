### Fixed

- CI keeps the Bazel repository archives that every job needs. Cache promotion evicted every archive before any action
  result, so each job refetched the Zig toolchains from ziglang.org (up to 489 s under throttling). The cap now evicts one
  unit at a time, the one the fewest queue jobs used first, and only as many compressed bytes as it must.
