//! On-disk sharded CAS layout, atomic verified insertion, startup scan, and link/clone staging.

use std::fs::{self, File, FileTimes};
use std::io;
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use gang_types::Digest;
use rustix::fs::{Mode, OFlags, RawMode, fchmod, openat};
use vfs_store::{FilePolicy, GroupId, ObjectPath, PartitionLayout, UnixMode};

use crate::lru::{BlobMode, CacheKey};

pub(crate) struct GangLayout;

impl PartitionLayout for GangLayout {
    type Key = CacheKey;

    fn object_path(&self, key: &CacheKey) -> io::Result<ObjectPath> {
        ObjectPath::new(
            shard_dir_name(&key.digest).into(),
            entry_file_name(*key).into(),
        )
    }

    fn parse_object(&self, shard: &str, file: &str, observed_size: u64) -> Option<CacheKey> {
        let (digest, mode) = parse_entry_name(file)?;
        (observed_size == digest.size() && shard == shard_dir_name(&digest))
            .then_some(CacheKey::new(digest, mode))
    }

    fn file_policy(&self, key: &CacheKey) -> FilePolicy {
        let mode = match key.mode {
            BlobMode::Plain => UnixMode::READ_ALL,
            BlobMode::Executable => UnixMode::READ_EXEC_ALL,
        };
        FilePolicy {
            mode,
            timestamp: Some(deterministic_mtime()),
        }
    }

    fn directory_mode(&self) -> UnixMode {
        UnixMode::DIR_ALL
    }

    fn group(&self) -> Option<GroupId> {
        None
    }
}

/// Unix timestamp for `2000-01-01T00:00:00Z` applied to every stored CAS file.
pub const DETERMINISTIC_MTIME_SECS: u64 = 946_684_800;

/// Subdirectory inside the CAS root holding temporary staging files.
pub const TMP_DIR_NAME: &str = "tmp";

/// Legacy temporary directory name also cleaned during startup scan.
const DOT_TMP_DIR_NAME: &str = ".tmp";

/// Returns the deterministic [`SystemTime`] (`2000-01-01T00:00:00Z`).
#[must_use]
pub fn deterministic_mtime() -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(DETERMINISTIC_MTIME_SECS)
}

/// Returns the two-character lowercase hexadecimal shard directory name for `digest`.
#[must_use]
pub fn shard_dir_name(digest: &Digest) -> String {
    format!("{:02x}", digest.hash()[0])
}

/// Returns the filename (`<64-hex>-<size>` or `<64-hex>-<size>.x`) for `key`.
#[must_use]
pub fn entry_file_name(key: CacheKey) -> String {
    let hex = key.digest.hex();
    let size = key.digest.size();
    match key.mode {
        BlobMode::Plain => format!("{hex}-{size}"),
        BlobMode::Executable => format!("{hex}-{size}.x"),
    }
}

/// Returns the full path (`<root>/<hh>/<hex>-<size>[.x]`) for `key`.
#[must_use]
pub fn blob_path(root: &Path, key: CacheKey) -> PathBuf {
    root.join(shard_dir_name(&key.digest))
        .join(entry_file_name(key))
}

/// Parses a CAS entry filename into `(Digest, BlobMode)`, rejecting malformed names and
/// [`Digest::EMPTY`].
#[must_use]
pub fn parse_entry_name(name: &str) -> Option<(Digest, BlobMode)> {
    let (stem, mode) = match name.strip_suffix(".x") {
        Some(stem) => (stem, BlobMode::Executable),
        None => (name, BlobMode::Plain),
    };
    let (hex_part, size_part) = stem.split_once('-')?;
    if hex_part.len() != 64
        || !hex_part
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    {
        return None;
    }
    if size_part.is_empty() || !size_part.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let size = size_part.parse::<u64>().ok()?;
    let digest = Digest::from_hex_and_size(hex_part, size).ok()?;
    if digest.is_empty() {
        return None;
    }
    Some((digest, mode))
}

/// Returns the POSIX permission [`Mode`] for `mode` (`0444` plain, `0555` executable).
#[must_use]
pub const fn file_mode(mode: BlobMode) -> Mode {
    let read_all = Mode::RUSR.union(Mode::RGRP).union(Mode::ROTH);
    match mode {
        BlobMode::Plain => read_all,
        BlobMode::Executable => read_all
            .union(Mode::XUSR)
            .union(Mode::XGRP)
            .union(Mode::XOTH),
    }
}

/// Applies deterministic `2000-01-01T00:00:00Z` timestamps and immutable permissions to `file`.
///
/// # Errors
///
/// Returns any OS error updating timestamps or permission bits.
pub fn normalize_file(file: &File, mode: BlobMode) -> io::Result<()> {
    let stamp = deterministic_mtime();
    let times = FileTimes::new().set_accessed(stamp).set_modified(stamp);
    file.set_times(times)?;
    fchmod(file, file_mode(mode))?;
    Ok(())
}

/// An entry discovered during startup scanning.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScannedEntry {
    /// Entry key.
    pub key: CacheKey,
    /// Verified on-disk byte size matching `key.digest.size()`.
    pub size: u64,
    /// Monotonic LRU ordering stamp derived from `atime` (or `ctime` on `noatime` mounts).
    pub stamp: u64,
}

/// Result of scanning the CAS directory tree at startup.
#[derive(Debug, Default)]
pub struct ScanReport {
    /// Valid entries discovered on disk.
    pub entries: Vec<ScannedEntry>,
    /// Total valid bytes across `entries`.
    pub total_bytes: u64,
    /// Number of stale temp, malformed, or size-mismatched files removed.
    pub removed_corrupt_or_stale: u64,
}

/// Scans `<root>` in parallel, normalizes existing shard permissions, and removes stale temp
/// files, malformed names, and size-mismatched files before reconstructing the LRU.
///
/// # Errors
///
/// Returns an error if `root` cannot be read or `<root>/tmp` cannot be prepared.
pub fn scan_cas_root(root: &Path) -> io::Result<ScanReport> {
    fs::create_dir_all(root)?;
    let mut removed = 0_u64;

    for temp_name in [TMP_DIR_NAME, DOT_TMP_DIR_NAME] {
        let temp_path = root.join(temp_name);
        if temp_path.exists() {
            fs::remove_dir_all(&temp_path)?;
            removed = removed.saturating_add(1);
        }
    }
    let temp = root.join(TMP_DIR_NAME);
    fs::create_dir_all(&temp)?;
    fchmod(File::open(temp)?, Mode::RWXU)?;

    let mut shard_dirs = Vec::new();
    for entry_res in fs::read_dir(root)? {
        let entry = entry_res?;
        let file_name = entry.file_name();
        let Some(name) = file_name.to_str() else {
            remove_unknown_path(&entry.path())?;
            removed = removed.saturating_add(1);
            continue;
        };
        if name == TMP_DIR_NAME {
            continue;
        }
        let is_valid_shard = name.len() == 2
            && name
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
            && entry.file_type()?.is_dir();
        if !is_valid_shard {
            remove_unknown_path(&entry.path())?;
            removed = removed.saturating_add(1);
            continue;
        }
        shard_dirs.push((name.to_owned(), entry.path()));
    }

    if shard_dirs.is_empty() {
        return Ok(ScanReport {
            entries: Vec::new(),
            total_bytes: 0,
            removed_corrupt_or_stale: removed,
        });
    }

    let worker_count = std::thread::available_parallelism()
        .map_or(1, std::num::NonZeroUsize::get)
        .min(shard_dirs.len())
        .clamp(1, 16);
    let chunk_size = shard_dirs.len().div_ceil(worker_count);

    let shard_results: Vec<io::Result<ScanReport>> = std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(worker_count);
        for chunk in shard_dirs.chunks(chunk_size) {
            handles.push(scope.spawn(|| scan_shard_batch(chunk)));
        }
        let mut out = Vec::with_capacity(handles.len());
        for handle in handles {
            match handle.join() {
                Ok(res) => out.push(res),
                Err(_) => out.push(Err(io::Error::other("startup shard scan worker panicked"))),
            }
        }
        out
    });

    let mut report = ScanReport {
        entries: Vec::new(),
        total_bytes: 0,
        removed_corrupt_or_stale: removed,
    };
    for partial in shard_results {
        let partial = partial?;
        report.entries.extend(partial.entries);
        report.total_bytes = report.total_bytes.saturating_add(partial.total_bytes);
        report.removed_corrupt_or_stale = report
            .removed_corrupt_or_stale
            .saturating_add(partial.removed_corrupt_or_stale);
    }
    Ok(report)
}

fn scan_shard_batch(shards: &[(String, PathBuf)]) -> io::Result<ScanReport> {
    let mut report = ScanReport::default();
    for (shard_name, shard_path) in shards {
        let shard = open_dir(shard_path)?;
        let raw_mode = RawMode::try_from(GangLayout.directory_mode().bits()).unwrap_or(0);
        let mode = Mode::from_raw_mode(raw_mode);
        if Mode::from_raw_mode(rustix::fs::fstat(&shard)?.st_mode) != mode {
            fchmod(&shard, mode)?;
        }
        for entry_res in fs::read_dir(shard_path)? {
            let entry = entry_res?;
            let path = entry.path();
            let meta = match fs::symlink_metadata(&path) {
                Ok(meta) => meta,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            if !meta.file_type().is_file() {
                remove_unknown_path(&path)?;
                report.removed_corrupt_or_stale = report.removed_corrupt_or_stale.saturating_add(1);
                continue;
            }
            let Some((digest, mode)) = entry
                .file_name()
                .to_str()
                .and_then(parse_entry_name)
                .filter(|(digest, _)| shard_dir_name(digest) == *shard_name)
            else {
                fs::remove_file(&path)?;
                report.removed_corrupt_or_stale = report.removed_corrupt_or_stale.saturating_add(1);
                continue;
            };

            if meta.len() != digest.size() {
                fs::remove_file(&path)?;
                report.removed_corrupt_or_stale = report.removed_corrupt_or_stale.saturating_add(1);
                continue;
            }

            let stamp = metadata_lru_stamp(&meta);
            report.entries.push(ScannedEntry {
                key: CacheKey::new(digest, mode),
                size: digest.size(),
                stamp,
            });
            report.total_bytes = report.total_bytes.saturating_add(digest.size());
        }
    }
    Ok(report)
}

fn metadata_lru_stamp(meta: &fs::Metadata) -> u64 {
    let atime_secs = u64::try_from(meta.atime()).unwrap_or(0);
    let atime_nsec = u64::try_from(meta.atime_nsec()).unwrap_or(0);
    // `mtime` is normalized to `DETERMINISTIC_MTIME_SECS`. If `atime` still equals it, the mount
    // is likely `noatime` or the file has not been read since creation; fall back to `ctime`.
    let (secs, nsecs) = if atime_secs == DETERMINISTIC_MTIME_SECS && atime_nsec == 0 {
        (
            u64::try_from(meta.ctime()).unwrap_or(atime_secs),
            u64::try_from(meta.ctime_nsec()).unwrap_or(0),
        )
    } else {
        (atime_secs, atime_nsec)
    };
    secs.saturating_mul(1_000_000_000).saturating_add(nsecs)
}

fn remove_unknown_path(path: &Path) -> io::Result<()> {
    let meta = fs::symlink_metadata(path)?;
    if meta.file_type().is_dir() {
        fs::remove_dir_all(path)
    } else {
        fs::remove_file(path)
    }
}

/// Creates an empty file at `dest` with `mode` and deterministic `mtime = 2000-01-01T00:00:00Z`.
///
/// # Errors
///
/// Returns any filesystem error creating or normalizing `dest`.
pub fn create_empty_file(dest: &Path, mode: BlobMode) -> io::Result<()> {
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent)?;
    }
    let file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(dest)?;
    normalize_file(&file, mode)?;
    Ok(())
}

fn open_dir(path: &Path) -> io::Result<rustix::fd::OwnedFd> {
    Ok(openat(
        rustix::fs::CWD,
        path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )?)
}

#[cfg(test)]
mod tests {
    use gang_types::Digest;

    use super::{entry_file_name, parse_entry_name, shard_dir_name};
    use crate::lru::BlobMode;

    #[test]
    fn parses_plain_and_executable_names_and_rejects_invalid() {
        let digest = Digest::from_bytes(b"layout-test");
        let plain = entry_file_name(crate::lru::CacheKey::new(digest, BlobMode::Plain));
        let exec = entry_file_name(crate::lru::CacheKey::new(digest, BlobMode::Executable));

        assert_eq!(parse_entry_name(&plain), Some((digest, BlobMode::Plain)));
        assert_eq!(
            parse_entry_name(&exec),
            Some((digest, BlobMode::Executable))
        );
        assert_eq!(shard_dir_name(&digest), digest.hex()[..2]);

        let empty_name = format!("{}-0", Digest::EMPTY.hex());
        assert_eq!(parse_entry_name(&empty_name), None);
        assert_eq!(parse_entry_name("not-a-valid-entry"), None);
        assert_eq!(
            parse_entry_name(&format!(
                "{}-{}",
                digest.hex().to_ascii_uppercase(),
                digest.size()
            )),
            None
        );
    }
}
