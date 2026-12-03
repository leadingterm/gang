### Fixed

- Large blocked actions can drain a worker at any priority tier without losing it to smaller arrivals. Gate keeps its existing sticky hold; other tiers can claim their own hold after 30 seconds. A stalled hold renews on the same worker without reopening it to refill. Fleets with multiple workers leave at least one unheld, and new holds obey the fleet's 10:3:1 tier credits.

### Changed

- The optional `[actions.headroom]` table sets the aging wait and the stalled-hold interval. Do not set it until every controller and worker is running this version: older binaries reject the unknown table.
