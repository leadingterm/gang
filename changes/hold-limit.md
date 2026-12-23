### Changed

- A fleet may hold at most two fifths of its drainable workers, rounded up (at least one), where it held all but one: 5 of 12 workers instead of 11, 6 of 13, 2 of 4. In a replay of one deployment's traffic on 12 workers, builds with an 8+ core action finish in 0.91 to 1.04 of v0.4.14's time (p90 of their wall time 1.16 to 1.39, 1 to 3 of 40 builds more than 1.5 times later), the other builds in 0.70 to 0.89, and the p90 wait of small Gate actions stays at 8 to 10 s (v0.4.14: 8 to 9 s). Other fleet sizes follow the same rule but were not replayed. Operators will see fewer held workers, with the rest of the fleet running other work, and a cohort of whole-worker actions on 13 workers can start its last action a minute later.

### Upgrade notes

- The share of its workers a fleet may hold (two fifths, where v0.4.14 held all but one) is not configurable. A rollback to v0.4.14 restores the old limit.
