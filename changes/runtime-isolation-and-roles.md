### Added
- Configurable combined, scheduler and stateless cache-proxy server roles.
- Dedicated control and data runtimes, with bounded concurrent public cache RPCs.

### Fixed
- Keep DynamoDB connection drivers on the control runtime and separate public and worker S3
  connection pools so public runtime saturation cannot stall shared backend transports.
