### Fixed

- The controller no longer goes silent for 120 to 230 ms every 30 s on a small host. Each learned-history flush encoded, hashed and compared all of the learned records on the single control thread; it now writes only the keys that changed since the previous flush, and keeps any it could not write until storage accepts them.

### Changed

- A learned-history record the controller never changed is no longer rewritten or deleted by omission: records of a format or window it cannot read, and source profiles that left memory, stay until their own expiry. A record whose entry is evicted is deleted.
