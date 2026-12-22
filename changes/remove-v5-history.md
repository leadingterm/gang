### Removed

- The decoder of resource history snapshots in format v5, which v0.4.11 and older wrote. v0.4.12 migrated the v5 records it found; every v5 record expired from production on 2026-12-17 at the latest, since v0.4.11 stopped writing on 2026-12-10 and `history_window` is 7 days. A live v5 record that turns up anyway is skipped like any other record the controller cannot decode: it is counted and logged at restore (`learned history records in a format this controller does not read were discarded`), the records around it restore, and the controller starts.

### Upgrade notes

- v0.4.15 reads learned resource history only from v0.4.12 and later. Upgrading from v0.4.11 or older discards the history, which starts cold; duration history is unaffected.
