//! Content-addressed storage mechanics for Gang's native execution engine.
//!
//! Provides the local disk CAS (`DiskCas`), single-flight deduplication, tiered fast/slow store
//! composition, directory tree cache, bounded zstd transport codec, and controller-backed remote
//! CAS gRPC client.

mod codec;
mod disk;
mod fastcdc;
mod flight;
mod layout;
mod lru;
mod pins;
mod relay;
mod remote;
mod resource;
mod scratch;
mod small_blobs;
mod stats;
#[cfg(test)]
mod testing;
mod tiered;
mod trees;

pub use codec::{
    Compression, DEFAULT_ZSTD_LEVEL, FrameBudget, STREAM_CHUNK_BYTES, ZstdCompressor, ZstdDecoder,
    compress_zstd, compress_zstd_stream, decompress_zstd_bounded, decompress_zstd_stream,
    max_frame_budget, verify_identity_stream, zstd_bound,
};
pub use disk::{DiskCas, WriteOutcome};
pub use fastcdc::{
    AVG_CHUNK_SIZE, CHUNK_THRESHOLD, FastCdcChunker, MAX_CHUNK_SIZE, MIN_CHUNK_SIZE,
};
pub use flight::SingleFlight;
pub use layout::{
    DETERMINISTIC_MTIME_SECS, ScanReport, ScannedEntry, TMP_DIR_NAME, blob_path,
    deterministic_mtime, entry_file_name, file_mode, parse_entry_name, scan_cas_root,
    shard_dir_name,
};
pub use lru::{BlobMode, CacheKey, EvictedEntry, InsertOutcome, PinKind, SHARD_COUNT, ShardedLru};
pub use pins::CasPin;
pub use relay::{
    MAX_TREE_RESOLVE_BYTES, MAX_TREE_RESOLVE_DIRECTORIES, RELAY_ABANDON_AFTER, RELAY_HEDGE_DELAY,
    RELAY_MAX_IN_FLIGHT, Relay, RelayResult, TREE_RESOLVE_MAX_IN_FLIGHT, TreeResolveOutcome,
    TreeResolveResult,
};
pub use remote::{RemoteCas, RemoteCasConfig};
pub use resource::{ResourceName, ResourceNameError};
pub use scratch::{
    AttemptQuota, AttemptReservation, LiveScratchUsage, ScratchCharge, ScratchLedger, ScratchUsage,
    StoreCharge, StoreQuota, StoreScratchUsage,
};
pub use small_blobs::{SmallBlobCache, SmallBlobEvent};
pub use stats::CasStats;
pub use tiered::{
    FetchOutcome, OwnedInput, RELAYED_READS_PER_ATTEMPT, ReadSource, ReadStats, SharedPortError,
    Tiered,
};
pub use trees::{DownloadWindow, EvictedTree, TreeCache, TreeCacheConfig, TreeLease};
