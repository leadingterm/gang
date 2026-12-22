### Fixed
- An instance's launch time is always the one EC2 reports. When EC2 stopped tagging a member with its group (as it does when ASG detaches it) or did not know a new one yet, the controller stamped the member with the current time, so its identity changed on every pass. The controller now asks EC2 for the instance by id, and leaves out a member EC2 does not know yet until it does.
