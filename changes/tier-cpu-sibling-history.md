### Fixed

- Freshly measured lower-tier elastic CPU no longer blocks higher-priority admission. Protected floors at every tier, same-tier pressure, and physical memory and disk limits still apply.
- New Bazel targets can use measured CPU history from at least five sibling targets before falling back to the cold-start estimate. CPU, memory, and disk resolve independently, so partial exact history cannot suppress another resource's cold default.
