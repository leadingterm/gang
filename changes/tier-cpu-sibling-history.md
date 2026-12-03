### Fixed

- Freshly measured lower-tier elastic CPU no longer blocks higher-priority admission. Protected floors at every tier, same-tier pressure, and physical memory and disk limits still apply.
- New Bazel targets can use measured CPU history from at least five sibling targets before falling back to the cold-start estimate. Partial exact history keeps unmeasured resources at zero unless another exact key or a client floor supplies them.
- Workers measure allocated disk at attempt exit, so short actions contribute disk usage even when they finish between periodic samples.
