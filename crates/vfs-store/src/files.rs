use std::ffi::OsString;
use std::fmt;
use std::fs::{File, FileTimes};
use std::io::{self, Write as _};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

use parking_lot::Mutex;
use rustix::fs::{
    AtFlags, Dev, Dir, FileType, FlockOperation, Mode, OFlags, RawMode, fchmod, fchown, flock,
    fstat, linkat, mkdirat, openat, renameat, statat, unlinkat,
};
use rustix::io::Errno;
use rustix::process::Gid;

use crate::jobs::BlockingJobs;
use crate::lru::{IndexKey, SharedCharge};
use crate::object::ObjectKey;

const DIRECTORY: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);
const READ_ONLY: OFlags = OFlags::RDONLY
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC)
    .union(OFlags::NONBLOCK);
const TEMP_DIR: &str = "tmp";

/// A validated location under the opened partition: one shard and one file name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectPath {
    shard: Box<str>,
    file: Box<str>,
}

impl ObjectPath {
    /// Creates a path with no absolute names, dot components, slash or NUL.
    ///
    /// # Errors
    ///
    /// Returns `InvalidInput` for invalid or reserved components.
    pub fn new(shard: Box<str>, file: Box<str>) -> io::Result<Self> {
        if !valid_name(&shard) || !valid_name(&file) || shard.as_ref() == TEMP_DIR {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid object path",
            ));
        }
        Ok(Self { shard, file })
    }
}

fn valid_name(name: &str) -> bool {
    !matches!(name, "" | "." | "..") && !name.bytes().any(|byte| matches!(byte, b'/' | 0))
}

/// Validated Unix permission bits (`0o0000..=0o7777`), excluding file-type bits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UnixMode(u32);

impl UnixMode {
    /// Mask covering all Unix permission and special mode bits (`0o7777`).
    pub const PERMISSION_BITS: u32 = 0o7777;
    /// Read-only for owner (`0400`).
    pub const READ_USER: Self = Self(0o0400);
    /// Read-only for owner and group (`0440`).
    pub const READ_GROUP: Self = Self(0o0440);
    /// Read-only for all users (`0444`).
    pub const READ_ALL: Self = Self(0o0444);
    /// Read and execute for all users (`0555`).
    pub const READ_EXEC_ALL: Self = Self(0o0555);
    /// Owner-only directory (`0700`).
    pub const DIR_USER: Self = Self(0o0700);
    /// Owner read/write/traverse and group read/traverse directory (`0750`).
    pub const DIR_GROUP: Self = Self(0o0750);
    /// Owner read/write/traverse and world read/traverse directory (`0755`).
    pub const DIR_ALL: Self = Self(0o0755);
    /// Mask covering user, group, and other write permission bits (`0o0222`).
    const WRITE_BITS: u32 = 0o0222;

    /// Constructs a [`UnixMode`] if `bits` contains only permission bits (`0o0000..=0o7777`).
    #[must_use]
    pub const fn try_new(bits: u32) -> Option<Self> {
        if (bits & !Self::PERMISSION_BITS) != 0 {
            return None;
        }
        Some(Self(bits))
    }

    /// Returns the raw validated permission bits (`0o0000..=0o7777`).
    #[must_use]
    pub const fn bits(self) -> u32 {
        self.0
    }

    /// Returns `true` if any user, group, or other write bit is set.
    #[must_use]
    pub const fn is_writable(self) -> bool {
        (self.0 & Self::WRITE_BITS) != 0
    }

    pub(crate) fn to_rustix(self) -> Mode {
        let raw = RawMode::try_from(self.0).unwrap_or(0);
        Mode::from_raw_mode(raw)
    }
}

impl fmt::Display for UnixMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:04o}", self.0)
    }
}

/// Portable numeric POSIX group identifier (`gid`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GroupId(u32);

impl GroupId {
    /// Constructs a [`GroupId`] from its raw numeric `gid`.
    #[must_use]
    pub const fn new(raw: u32) -> Self {
        Self(raw)
    }

    /// Returns the raw numeric `gid`.
    #[must_use]
    pub const fn as_raw(self) -> u32 {
        self.0
    }

    pub(crate) fn to_rustix(self) -> Gid {
        Gid::from_raw(self.0)
    }
}

impl fmt::Display for GroupId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// The immutable file attributes expected at publication and reopen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FilePolicy {
    /// Unix permission bits. The store rejects writable published modes.
    pub mode: UnixMode,
    /// Fixed atime and mtime if the product requires deterministic attributes.
    pub timestamp: Option<SystemTime>,
}

/// Product policy describing the layout within a partition. It must not perform filesystem I/O.
pub trait PartitionLayout: Send + Sync + 'static {
    /// Verified identity, including representation or layout variants.
    type Key: ObjectKey + IndexKey;

    /// Returns the canonical sharded name for a key.
    ///
    /// # Errors
    ///
    /// Returns `InvalidInput` when the layout cannot represent the key.
    fn object_path(&self, key: &Self::Key) -> io::Result<ObjectPath>;

    /// Recognizes exactly the canonical on-disk names for the layout.
    fn parse_object(&self, shard: &str, file: &str, observed_size: u64) -> Option<Self::Key>;

    /// Returns the immutable file attributes for a key.
    fn file_policy(&self, key: &Self::Key) -> FilePolicy;

    /// Returns the mode expected on public shard directories.
    fn directory_mode(&self) -> UnixMode;

    /// Returns the required group of the partition and its objects, if applicable.
    fn group(&self) -> Option<GroupId>;
}

pub(crate) struct Files {
    root: File,
    temp: File,
    device: Dev,
    group: Option<Gid>,
    directory_mode: Mode,
    shard_creation: Mutex<()>,
    sequence: AtomicU64,
}

pub(crate) enum OpenFile {
    Missing,
    Invalid,
    Valid(File),
}

impl Files {
    pub(crate) fn new(
        root: File,
        directory_mode: UnixMode,
        group: Option<GroupId>,
    ) -> io::Result<Self> {
        let directory_mode = directory_mode.to_rustix();
        let group = group.map(GroupId::to_rustix);
        let stat = fstat(&root)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::Directory
            || !group_matches(&stat, group)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid partition root",
            ));
        }
        let device = stat.st_dev;
        flock(&root, FlockOperation::NonBlockingLockExclusive)?;
        let temp = ensure_directory(&root, TEMP_DIR, Mode::RWXU, group, device)?;
        clean_temporary(&temp)?;
        Ok(Self {
            root,
            temp,
            device,
            group,
            directory_mode,
            shard_creation: Mutex::new(()),
            sequence: AtomicU64::new(0),
        })
    }

    pub(crate) fn stage(&self) -> io::Result<Staging<'_>> {
        self.stage_at(&self.temp)
    }

    pub(crate) fn stage_at<'directory>(
        &self,
        directory: &'directory File,
    ) -> io::Result<Staging<'directory>> {
        loop {
            let name = self.next_stage_name();
            let create =
                OFlags::RDWR | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
            match openat(directory, name.as_str(), create, Mode::RUSR | Mode::WUSR) {
                Ok(fd) => {
                    return Ok(Staging {
                        directory,
                        name,
                        writer: File::from(fd),
                        unlinked: false,
                    });
                }
                Err(Errno::EXIST) => {}
                Err(error) => return Err(error.into()),
            }
        }
    }

    fn next_stage_name(&self) -> String {
        let sequence = self.sequence.fetch_add(1, Ordering::Relaxed);
        format!("stage-{}-{sequence}", std::process::id())
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn clone_at<'directory>(
        &self,
        directory: &'directory File,
        source: &File,
    ) -> io::Result<Staging<'directory>> {
        let staging = self.stage_at(directory)?;
        rustix::fs::ioctl_ficlone(&staging.writer, source)?;
        Ok(staging)
    }

    #[cfg(target_os = "macos")]
    pub(crate) fn clone_at<'directory>(
        &self,
        directory: &'directory File,
        source: &File,
    ) -> io::Result<Staging<'directory>> {
        loop {
            let name = self.next_stage_name();
            match rustix::fs::fclonefileat(
                source,
                directory,
                &*name,
                rustix::fs::CloneFlags::empty(),
            ) {
                Ok(()) => {
                    let writer = openat(directory, &*name, READ_ONLY, Mode::empty());
                    match writer {
                        Ok(fd) => {
                            return Ok(Staging {
                                directory,
                                name,
                                writer: File::from(fd),
                                unlinked: false,
                            });
                        }
                        Err(error) => {
                            let _ = unlinkat(directory, &*name, AtFlags::empty());
                            return Err(error.into());
                        }
                    }
                }
                Err(Errno::EXIST) => {}
                Err(error) => return Err(error.into()),
            }
        }
    }

    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    pub(crate) fn clone_at<'directory>(
        &self,
        _directory: &'directory File,
        _source: &File,
    ) -> io::Result<Staging<'directory>> {
        Err(io::ErrorKind::Unsupported.into())
    }

    pub(crate) fn prepare_shard(&self, path: &ObjectPath) -> io::Result<File> {
        let _creation = self.shard_creation.lock();
        ensure_directory(
            &self.root,
            &path.shard,
            self.directory_mode,
            self.group,
            self.device,
        )
    }

    pub(crate) fn publish(&self, staging: &Staging<'_>, path: &ObjectPath) -> io::Result<()> {
        let shard = self.prepare_shard(path)?;
        staging.link(&shard, Path::new(&*path.file))
    }

    pub(crate) fn promote(&self, temporary: &TempName, path: &ObjectPath) -> io::Result<()> {
        let shard = self.prepare_shard(path)?;
        temporary.link(&shard, Path::new(&*path.file))
    }

    pub(crate) fn finish(&self, staging: &Staging<'_>, policy: FilePolicy) -> io::Result<File> {
        staging.set_policy(policy, self.group)?;
        let file = staging.open_read_only()?;
        if !check_file(&file, policy, self.group, self.device)? {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "invalid backing file attributes",
            ));
        }
        Ok(file)
    }

    pub(crate) fn open(&self, path: &ObjectPath, policy: FilePolicy) -> io::Result<OpenFile> {
        let open = || -> io::Result<OpenFile> {
            let shard = File::from(openat(&self.root, &*path.shard, DIRECTORY, Mode::empty())?);
            self.check_shard(&shard)?;
            let file = File::from(openat(&shard, &*path.file, READ_ONLY, Mode::empty())?);
            if !check_file(&file, policy, self.group, self.device)? {
                return Ok(OpenFile::Invalid);
            }
            Ok(OpenFile::Valid(file))
        };
        match open() {
            Ok(file) => Ok(file),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(OpenFile::Missing),
            Err(error) => Err(error),
        }
    }

    pub(crate) fn scan<Layout: PartitionLayout>(
        &self,
        layout: &Layout,
        mut insert: impl FnMut(Layout::Key, u64, u64),
    ) -> io::Result<()> {
        for entry in Dir::read_from(&self.root)? {
            let entry = entry?;
            let Ok(shard_name) = entry.file_name().to_str() else {
                continue;
            };
            if !valid_name(shard_name) || shard_name == TEMP_DIR || shard_name == ".tmp" {
                continue;
            }
            let shard = match openat(&self.root, shard_name, DIRECTORY, Mode::empty()) {
                Ok(shard) => File::from(shard),
                Err(Errno::NOTDIR | Errno::LOOP | Errno::NOENT) => continue,
                Err(error) => return Err(error.into()),
            };
            self.check_shard(&shard)?;
            for entry in Dir::read_from(&shard)? {
                let entry = entry?;
                let Ok(file_name) = entry.file_name().to_str() else {
                    continue;
                };
                if !valid_name(file_name) {
                    continue;
                }
                let stat = statat(&shard, file_name, AtFlags::SYMLINK_NOFOLLOW)?;
                if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile
                    || stat.st_dev != self.device
                {
                    continue;
                }
                let Ok(size) = u64::try_from(stat.st_size) else {
                    continue;
                };
                if let Some(key) = layout.parse_object(shard_name, file_name, size) {
                    let access = u64::try_from(stat.st_atime).unwrap_or(0);
                    let change = u64::try_from(stat.st_ctime).unwrap_or(0);
                    insert(key, size, access.max(change));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn unlink(&self, path: &ObjectPath) -> io::Result<()> {
        match openat(&self.root, &*path.shard, DIRECTORY, Mode::empty()) {
            Ok(shard) => {
                let shard = File::from(shard);
                self.check_shard(&shard)?;
                match unlinkat(&shard, &*path.file, AtFlags::empty()) {
                    Ok(()) | Err(Errno::NOENT) => Ok(()),
                    Err(error) => Err(error.into()),
                }
            }
            Err(Errno::NOENT) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Unlinks a purged object from its shard directory, quarantining it into `tmp/` if
    /// unlinking in place fails so it cannot be rediscovered on restart, while still reporting
    /// the original unlink error.
    pub(crate) fn purge_unlink(&self, path: &ObjectPath) -> io::Result<()> {
        match openat(&self.root, &*path.shard, DIRECTORY, Mode::empty()) {
            Ok(shard) => {
                let shard = File::from(shard);
                self.check_shard(&shard)?;
                match unlinkat(&shard, &*path.file, AtFlags::empty()) {
                    Ok(()) | Err(Errno::NOENT) => Ok(()),
                    Err(error) => {
                        let _ = self.quarantine(&shard, &path.file);
                        Err(error.into())
                    }
                }
            }
            Err(Errno::NOENT) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    fn quarantine(&self, shard: &File, file: &str) -> io::Result<()> {
        let sequence = self.sequence.fetch_add(1, Ordering::Relaxed);
        let name = format!("purge-{}-{sequence}", std::process::id());
        renameat(shard, file, &self.temp, name.as_str())?;
        let _ = unlinkat(&self.temp, name.as_str(), AtFlags::empty());
        Ok(())
    }

    fn check_shard(&self, directory: &File) -> io::Result<()> {
        check_directory(directory, self.directory_mode, self.group, self.device)
    }
}

pub(crate) struct Staging<'directory> {
    directory: &'directory File,
    name: String,
    writer: File,
    unlinked: bool,
}

pub(crate) struct TempName {
    files: Arc<Files>,
    name: String,
    jobs: Arc<BlockingJobs>,
    runtime: tokio::runtime::Handle,
    charge: Arc<SharedCharge>,
}

impl TempName {
    pub(crate) fn charge(&self) -> &Arc<SharedCharge> {
        &self.charge
    }

    pub(crate) fn link(&self, directory: &File, name: &Path) -> io::Result<()> {
        Ok(linkat(
            &self.files.temp,
            &*self.name,
            directory,
            name,
            AtFlags::empty(),
        )?)
    }
}

impl Drop for TempName {
    fn drop(&mut self) {
        let files = Arc::clone(&self.files);
        let name = std::mem::take(&mut self.name);
        let charge = Arc::clone(&self.charge);
        let _runtime = self.runtime.enter();
        drop(self.jobs.spawn(move || {
            let _ = unlinkat(&files.temp, &*name, AtFlags::empty());
            drop(charge);
        }));
    }
}

/// Keeps any private copy charged until the owned file retires.
pub struct OwnedCharge<Charge> {
    _copy: Option<Charge>,
}

impl<Charge> OwnedCharge<Charge> {
    pub(crate) fn new(copy: Option<Charge>) -> Self {
        Self { _copy: copy }
    }
}

/// A newly published owned file not yet accepted by its caller.
pub struct OwnedFile<Charge> {
    cleanup: OwnedName,
    charge: Charge,
    supplied_source: bool,
}

struct OwnedName {
    directory: File,
    name: OsString,
    armed: bool,
}

impl<Charge> OwnedFile<Charge> {
    pub(crate) fn new(directory: File, name: OsString, charge: Charge) -> Self {
        Self {
            cleanup: OwnedName {
                directory,
                name,
                armed: true,
            },
            charge,
            supplied_source: false,
        }
    }

    pub(crate) fn with_source(mut self, supplied_source: bool) -> Self {
        self.supplied_source = supplied_source;
        self
    }

    /// Reports whether this waiter supplied the source used to fetch the object.
    #[must_use]
    pub const fn supplied_source(&self) -> bool {
        self.supplied_source
    }

    /// Accepts the file and passes responsibility for its lifetime and quota to the caller.
    #[must_use]
    pub fn adopt(mut self) -> Charge {
        self.cleanup.armed = false;
        self.charge
    }
}

impl Drop for OwnedName {
    fn drop(&mut self) {
        if self.armed {
            let _ = unlinkat(&self.directory, self.name.as_os_str(), AtFlags::empty());
        }
    }
}

impl Staging<'_> {
    pub(crate) fn write(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.writer.write_all(bytes)
    }

    pub(crate) fn set_policy(&self, policy: FilePolicy, group: Option<Gid>) -> io::Result<()> {
        if policy.mode.is_writable() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "writable backing mode",
            ));
        }
        if let Some(group) = group {
            fchown(&self.writer, None, Some(group))?;
        }
        fchmod(&self.writer, policy.mode.to_rustix())?;
        if let Some(stamp) = policy.timestamp {
            self.writer
                .set_times(FileTimes::new().set_accessed(stamp).set_modified(stamp))?;
        }
        Ok(())
    }

    fn open_read_only(&self) -> io::Result<File> {
        let file = File::from(openat(
            self.directory,
            &*self.name,
            READ_ONLY,
            Mode::empty(),
        )?);
        let expected = fstat(&self.writer)?;
        let observed = fstat(&file)?;
        if expected.st_ino != observed.st_ino || expected.st_dev != observed.st_dev {
            return Err(io::Error::other("staged backing changed identity"));
        }
        Ok(file)
    }

    pub(crate) fn link(&self, directory: &File, name: &Path) -> io::Result<()> {
        linkat(
            self.directory,
            &*self.name,
            directory,
            name,
            AtFlags::empty(),
        )?;
        Ok(())
    }

    pub(crate) fn retain(
        mut self,
        files: Arc<Files>,
        jobs: Arc<BlockingJobs>,
        charge: Arc<SharedCharge>,
    ) -> TempName {
        self.unlinked = true;
        TempName {
            files,
            name: std::mem::take(&mut self.name),
            jobs,
            runtime: tokio::runtime::Handle::current(),
            charge,
        }
    }

    pub(crate) fn unlink(mut self) -> io::Result<()> {
        unlinkat(self.directory, &*self.name, AtFlags::empty())?;
        self.unlinked = true;
        Ok(())
    }
}

impl Drop for Staging<'_> {
    fn drop(&mut self) {
        if !self.unlinked {
            let _ = unlinkat(self.directory, &*self.name, AtFlags::empty());
        }
    }
}

fn ensure_directory(
    root: &File,
    name: &str,
    mode: Mode,
    group: Option<Gid>,
    device: Dev,
) -> io::Result<File> {
    let created = match mkdirat(root, name, mode) {
        Ok(()) => true,
        Err(Errno::EXIST) => false,
        Err(error) => return Err(error.into()),
    };
    let directory = File::from(openat(root, name, DIRECTORY, Mode::empty())?);
    if created {
        if let Some(group) = group {
            fchown(&directory, None, Some(group))?;
        }
        fchmod(&directory, mode)?;
    }
    check_directory(&directory, mode, group, device)?;
    Ok(directory)
}

fn check_directory(
    directory: &File,
    mode: Mode,
    group: Option<Gid>,
    device: Dev,
) -> io::Result<()> {
    let stat = fstat(directory)?;
    if stat.st_dev != device
        || !group_matches(&stat, group)
        || Mode::from_raw_mode(stat.st_mode) != mode
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "invalid backing directory attributes",
        ));
    }
    Ok(())
}

fn clean_temporary(directory: &File) -> io::Result<()> {
    for entry in Dir::read_from(directory)? {
        let entry = entry?;
        let name = entry.file_name();
        if matches!(name.to_bytes(), b"." | b"..") {
            continue;
        }
        unlinkat(directory, name, AtFlags::empty())?;
    }
    Ok(())
}

fn check_file(
    file: &File,
    policy: FilePolicy,
    group: Option<Gid>,
    device: Dev,
) -> io::Result<bool> {
    let stat = fstat(file)?;
    Ok(
        !(FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile
            || stat.st_dev != device
            || !group_matches(&stat, group)
            || policy.mode.is_writable()
            || Mode::from_raw_mode(stat.st_mode) != policy.mode.to_rustix()),
    )
}

fn group_matches(stat: &rustix::fs::Stat, group: Option<Gid>) -> bool {
    group.is_none_or(|required| stat.st_gid == required.as_raw())
}

#[cfg(test)]
mod tests {
    use super::{GroupId, UnixMode};

    #[test]
    fn unix_mode_accepts_permission_bits_and_rejects_file_type_bits() {
        assert_eq!(UnixMode::try_new(0o0000).map(UnixMode::bits), Some(0o0000));
        assert_eq!(UnixMode::try_new(0o0440).map(UnixMode::bits), Some(0o0440));
        assert_eq!(UnixMode::try_new(0o0755).map(UnixMode::bits), Some(0o0755));
        assert_eq!(UnixMode::try_new(0o7777).map(UnixMode::bits), Some(0o7777));
        assert_eq!(UnixMode::try_new(0o10000), None);
        assert_eq!(UnixMode::try_new(0o100_644), None);
        assert_eq!(UnixMode::try_new(u32::MAX), None);

        let Some(ro) = UnixMode::try_new(0o0440) else {
            panic!("0440 must be a valid mode");
        };
        assert!(!ro.is_writable());
        assert_eq!(ro.to_string(), "0440");
        assert_eq!(ro, UnixMode::READ_GROUP);

        let Some(rw) = UnixMode::try_new(0o0640) else {
            panic!("0640 must be a valid mode");
        };
        assert!(rw.is_writable());
        assert_eq!(rw.to_string(), "0640");
    }

    #[test]
    fn group_id_round_trips_raw_gid() {
        let gid = GroupId::new(42);
        assert_eq!(gid.as_raw(), 42);
        assert_eq!(gid.to_string(), "42");
        assert_eq!(gid.to_rustix().as_raw(), 42);
    }
}
