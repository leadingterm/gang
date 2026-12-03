### Fixed
- Preserve the action result while a killed Linux cgroup drains in the background. A worker
  stops accepting new work if stuck cgroups accumulate.
