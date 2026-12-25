### Changed

- `gang.cache.small_blob.lookups` counts the reads of the controller's small-blob cache. In v0.4.16 an existence check (`FindMissingBlobs`, `knows_present`) was counted as a lookup too, for blobs of any size, so the counters said nothing about reads. In v0.4.17 a check is not counted, copies nothing and does not make the blob look recently used; the read that follows marks it used.

### Upgrade notes

- `gang.cache.small_blob.lookups` falls on upgrade, mostly its `absent` series, because existence checks are no longer counted in it: alarms and dashboards on it need new thresholds, and a rollback to v0.4.16 counts them again.
