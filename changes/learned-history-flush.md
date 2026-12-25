### Fixed

- The controller no longer stalls its control thread at every learned-history flush. In v0.4.16 each flush encoded, hashed and compared all of the learned records on that thread; in v0.4.17 it writes only the keys that changed since the previous flush, and keeps any it could not write until storage accepts them.

### Changed

- A learned-history record the controller never changed is no longer rewritten or deleted by omission in v0.4.17: records of a format or window it cannot read, and source profiles that left memory, stay until their own expiry. A record whose entry is evicted is deleted.

### Upgrade notes

- Learned-history records keep their keys, encoding and expiry, so v0.4.16 reads every record v0.4.17 writes and a rollback loses nothing. Records a v0.4.17 controller never changed stay in the state database until they expire, where a v0.4.16 flush deleted the ones it did not hold.
