### Added

- Export controller and worker OpenTelemetry metrics to CloudWatch through their logs. New AWS images forward worker and standalone controller journals to separate deployment log groups.

### Changed

- Replace the periodic cache-admission log summary with CloudWatch gauges, a rejection counter and a permit-hold histogram.
