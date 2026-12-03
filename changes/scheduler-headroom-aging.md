### Fixed

- On a singleton fleet, an aged hold yields if its tier has spent its credit and another tier is entitled to dispatch.

- Large blocked actions can drain a worker at any priority tier without losing it to smaller arrivals. Heads can claim independent sticky holds after 30 seconds. Fleets with multiple workers leave at least one unheld, and other work prefers unheld workers. A transient disk hold does not move a draining head. New holds obey the fleet's 10:3:1 tier credits.

### Changed

- The optional `[actions.headroom]` table sets the queue-aging wait. Do not set it until every controller and worker is running this version: older binaries reject the unknown table. Hold age is reported in seconds by fleet and tier.
