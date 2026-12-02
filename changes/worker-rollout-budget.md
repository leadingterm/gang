### Fixed
- Keep compatible workers serving across release upgrades. Worker rollouts surge
  before draining the previous launch generation and share the per-fleet
  `scaling.max_cordons` budget with rate-based scale-in.

### Upgrade notes
- `scaling.max_cordons = 0` also pauses planned worker rollouts. Use a positive
  budget if the deployment needs the controller to roll its worker fleets.
