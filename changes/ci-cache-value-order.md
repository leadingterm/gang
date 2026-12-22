### Fixed

- Since v0.4.13 the CI cache cap evicted by use count alone, which dropped many small results that are slow to rebuild
  and kept large archives that are quick to download again; x86 shards ran about twice as long. It now evicts whole
  units, lowest value per byte first: an action result with its blobs, or a repository archive, ranked by the jobs that
  used it times the seconds losing it costs, per compressed byte.
