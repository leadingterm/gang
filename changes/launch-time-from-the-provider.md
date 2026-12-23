### Fixed
- An instance's launch time is always the one EC2 reports. When EC2 did not describe a group member by its group tag (a member leaving the group, or one launched moments ago) the controller stamped it with the current time, so its identity changed on every pass. The controller now asks EC2 once for every member the group census missed, and leaves a member EC2 does not know yet out of the fleet's instances until it does.

### Upgrade notes
- A group member EC2 has no record of yet (normally for a second or two after launch) is omitted from the fleet's instance list and counted as not yet launched, the same state as before the group launched it.
