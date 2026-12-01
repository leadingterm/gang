### Fixed

- Allow gate-tier actions without explicit client CPU floors to reclaim idle worker CPU under the existing utilization, Linux CPU PSI, headroom and reservation-ratio guards.
- Reserve non-reclaimable physical CPU protection for actions with explicit `cpu_count` or `cpu_millicores` floors, while retaining gate-tier dispatch priority, cgroup CPU weight, placement tie-breaking and audit logging.
