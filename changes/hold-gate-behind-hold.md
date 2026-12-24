### Fixed

- An aged Gate action that fits a worker only past an old hold of a lower tier now takes a hold of its own, as any other aged action that cannot start does. Since a hold closes to higher tiers after one `wait`, such an action was refused by the hold, which is not a capacity block, so it took no hold and waited for the lower tier's hold to end. It now takes the worker of a lower-tier hold beyond that tier's share, which moves aside, or another worker it can drain. In a replay of two days of one deployment's traffic the worst wait of medium Gate actions fell from 150 to 368 s in v0.4.15 to 119 to 133 s in v0.4.16 on the busier of the two days and was unchanged on the other; small Gate actions wait up to a second longer at p90 (8.9 to 10.5 s in v0.4.15, 9.8 to 10.7 s in v0.4.16, on the busier day).

### Upgrade notes

- No setting turns this off. A rollback to v0.4.15 restores the old behaviour, in which such an action waits for the lower tier's hold to end.
