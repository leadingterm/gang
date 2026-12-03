### Added

- Export controller and worker OpenTelemetry metrics to the deployment's `Gang/<deployment>` CloudWatch namespace. New AWS images forward worker and standalone controller journals to separate deployment log groups. Worker Logs IAM is scoped to the group's streams.

### Changed

- Replace the periodic cache-admission log summary with CloudWatch gauges, a rejection counter and a permit-hold histogram.
- Narrow the ECS execution role's CloudWatch Logs access from `:*` to `:log-stream:*`. The existing log group is preserved.
- The first apply replaces the standalone SQLite controller instance to configure journal shipping. Its state disk survives; expect brief controller downtime.
