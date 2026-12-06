### Changed

- Replace the running-total `gang.worker.cas.reservation_failures` metric with the per-interval counter `gang.worker.cas.reservation_refusals` (same `reason` dimension). The old metric is removed and no longer exported; update dashboards and alarms to the new name.
