### Fixed

- Fetch an input file again from the slow store when the local cache loses it between fetch and materialization, instead of failing the attempt with missing blobs. The attempt still reports the blob missing when the slow store no longer holds it.
