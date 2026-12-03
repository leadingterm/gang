//! Private files and directories, atomic writes, optional reads and filesystem space.
//!
//! Filesystem failures are surfaced as [`PathIo`], naming the action and path. Private directory
//! capabilities keep the verified descriptor open for subsequent file operations.

use std::collections::{HashSet, VecDeque};
use std::ffi::{CString, OsStr, OsString};
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};

use gang_types::Bytes;
/// Permission bits, as every mode-taking function of this module expects them.
pub use rustix::fs::Mode;
use rustix::fs::{OFlags, Stat};
use rustix::process::Uid;

use crate::PathIo;

/// Mode of files created by this module: owner read and write only.
pub const PRIVATE_FILE: Mode = Mode::RUSR.union(Mode::WUSR);

/// Mode of files everyone may read: owner read and write, everyone else read only.
pub const PUBLIC_FILE: Mode = PRIVATE_FILE.union(Mode::RGRP).union(Mode::ROTH);

/// Mode of directories created or tightened by this module: owner access only.
pub const PRIVATE_DIR: Mode = Mode::RWXU;

/// The write bits a private directory and a trusted parent must not grant.
const SHARED_WRITE: Mode = Mode::WGRP.union(Mode::WOTH);

/// Creates `path` and any missing parents as private directories, then checks the directory.
///
/// This is for directories Gang owns outright, such as those inside its own state or cache
/// roots. Use [`require_private_dir`] for directories the user names.
///
/// Every directory this call creates is [`PRIVATE_DIR`]. An existing `path` writable by group or
/// others is refused; any other existing `path` is tightened to [`PRIVATE_DIR`] when its
/// permissions differ, leaving its contents untouched. The path is walked without following links
/// implicitly. Every entered directory or link must be owned by the user or the filesystem root's
/// owner. A writable parent must be sticky and its entry owned by the user or the root's owner.
/// `..` is resolved relative to the opened directory. Existing parents are not changed.
///
/// # Errors
///
/// Returns an error when `path` cannot be created (including when it exists as a regular file),
/// when a directory or link on it is owned by another user or sits in a directory others can
/// write, when the final directory is not owned by the effective user or is writable by group or
/// others, or when permissions cannot be set. A sticky writable parent with a trusted entry is
/// allowed.
pub fn ensure_private_dir(path: &Path) -> Result<PrivateDir, PathIo> {
    ensure_private_dir_as(path, rustix::process::geteuid(), Path::new("/"))
}

/// Opens a private directory using the same walk and rules as [`ensure_private_dir`], but creates
/// and changes nothing. An existing directory writable by group or others is refused.
///
/// Returns `Ok(None)` if `path` or a parent is missing.
///
/// # Errors
///
/// Returns an error if the walk fails for a reason other than absence.
pub fn open_private_dir(path: &Path) -> Result<Option<PrivateDir>, PathIo> {
    open_private_dir_as(path, rustix::process::geteuid(), Path::new("/"))
}

/// Checks that `path` is a private directory, creating it when it is missing.
///
/// This is for directories the user names, in configuration or on the command line. A missing
/// `path` and any missing parents are created as [`PRIVATE_DIR`]. An existing directory is never
/// changed, because tightening a directory the user chose would change permissions they set.
/// The same ownership and traversal rules as [`ensure_private_dir`] apply.
///
/// # Errors
///
/// Returns [`PrivateDirError::NotPrivate`] when `path` exists with a mode other than
/// [`PRIVATE_DIR`]. Returns [`PrivateDirError::Io`] when `path` cannot be created, a directory or
/// link on it is owned by another user or sits in a directory others can write, or the final
/// directory is not owned by the effective user. A sticky writable parent with a trusted entry is
/// allowed.
pub fn require_private_dir(path: &Path) -> Result<PrivateDir, PrivateDirError> {
    require_private_dir_as(path, rustix::process::geteuid(), Path::new("/"))
}

/// Why [`require_private_dir`] refused a directory.
#[derive(Debug, thiserror::Error)]
pub enum PrivateDirError {
    /// The directory could not be created, opened or inspected, or its path was unsafe.
    #[error(transparent)]
    Io(#[from] PathIo),
    /// The directory exists with a mode other than [`PRIVATE_DIR`]. It was left unchanged.
    #[error("{} has mode {mode:04o}; a private directory must be 0700", .path.display())]
    NotPrivate {
        /// The directory that was refused.
        path: PathBuf,
        /// Its permission bits.
        mode: Mode,
    },
}

/// The body of [`ensure_private_dir`], checking ownership against `owner`.
///
/// `trusted` bounds the checks; directories outside it are not inspected.
fn ensure_private_dir_as(path: &Path, owner: Uid, trusted: &Path) -> Result<PrivateDir, PathIo> {
    open_private_dir_walk(path, owner, trusted, true)
}

/// Opens an existing private directory using the same checks as [`ensure_private_dir_as`].
fn open_private_dir_as(
    path: &Path,
    owner: Uid,
    trusted: &Path,
) -> Result<Option<PrivateDir>, PathIo> {
    match open_private_dir_walk(path, owner, trusted, false) {
        Ok(directory) => Ok(Some(directory)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Walks to a private directory, optionally creating missing components and tightening the leaf.
fn open_private_dir_walk(
    path: &Path,
    owner: Uid,
    trusted: &Path,
    create: bool,
) -> Result<PrivateDir, PathIo> {
    let opened = open_owned_dir(path, owner, trusted, create)?;
    if Mode::from_raw_mode(opened.stat.st_mode).intersects(SHARED_WRITE) {
        return Err(refused(path, "is writable by group or others"));
    }
    if create {
        tighten_open_dir(&opened.directory, &opened.stat, path)?;
    }
    Ok(PrivateDir {
        directory: opened.directory,
        path: path.to_path_buf(),
    })
}

/// The body of [`require_private_dir`], checking ownership against `owner`.
///
/// `trusted` bounds the checks; directories outside it are not inspected.
fn require_private_dir_as(
    path: &Path,
    owner: Uid,
    trusted: &Path,
) -> Result<PrivateDir, PrivateDirError> {
    let opened = open_owned_dir(path, owner, trusted, true)?;
    if opened.created {
        tighten_open_dir(&opened.directory, &opened.stat, path)?;
        return Ok(PrivateDir {
            directory: opened.directory,
            path: path.to_path_buf(),
        });
    }
    let mode = Mode::from_raw_mode(opened.stat.st_mode);
    if mode != PRIVATE_DIR {
        return Err(PrivateDirError::NotPrivate {
            path: path.to_path_buf(),
            mode,
        });
    }
    Ok(PrivateDir {
        directory: opened.directory,
        path: path.to_path_buf(),
    })
}

/// The most symbolic links one walk follows, as Linux's `MAXSYMLINKS`.
const MAX_LINKS: usize = 40;

/// A directory opened by [`open_owned_dir`].
struct OpenedDir {
    /// The open directory.
    directory: File,
    /// Its status, read from the descriptor.
    stat: Stat,
    /// Whether this call created it.
    created: bool,
}

/// One directory of a walk, held open.
struct Step {
    /// The open directory.
    directory: File,
    /// Its status, read from the descriptor.
    stat: Stat,
    /// Its physical path, which names it in refusals.
    path: PathBuf,
}

/// Opens `path` as a directory that `owner` owns, optionally creating missing components as
/// [`PRIVATE_DIR`].
///
/// The walk starts at `/` and opens one component at a time relative to the directory before it,
/// never following a link implicitly, so every check is made on the directory that is then used.
/// Every parent and entered entry is checked before descent, link resolution, or creation.
/// Refusals are permission errors naming the offending directory.
///
/// `trusted` bounds the checks: directories outside it are not inspected. Production passes the
/// filesystem root.
fn open_owned_dir(
    path: &Path,
    owner: Uid,
    trusted: &Path,
    create: bool,
) -> Result<OpenedDir, PathIo> {
    let root = Path::new("/");
    let root_step = open_step(None, root, root)?;
    let root_owner = root_step.stat.st_uid;
    walk_owned_dir(path, owner, trusted, create, &root_step, root_owner)
}

fn walk_owned_dir(
    path: &Path,
    owner: Uid,
    trusted: &Path,
    create: bool,
    root_step: &Step,
    root_owner: u32,
) -> Result<OpenedDir, PathIo> {
    let absolute = std::path::absolute(path).map_err(PathIo::at("resolve directory", path))?;
    let root = root_step.path.as_path();
    let mut current = Step {
        directory: root_step
            .directory
            .try_clone()
            .map_err(PathIo::at("open directory", root))?,
        stat: root_step.stat,
        path: root.to_path_buf(),
    };
    let mut pending = components(&absolute);
    let mut links = 0;
    let mut created = false;
    while let Some(name) = pending.pop_front() {
        let last = pending.is_empty();
        let entry = if name == ".." {
            current.path.parent().unwrap_or(root).to_path_buf()
        } else {
            current.path.join(&name)
        };
        let stat = if let Some(stat) = lstat_at(&current.directory, &name, &entry)? {
            stat
        } else {
            check_trusted(&current, owner.as_raw(), owner, root_owner, trusted)?;
            if !create {
                return Err(PathIo::new(
                    "open directory",
                    &entry,
                    io::ErrorKind::NotFound.into(),
                ));
            }
            match rustix::fs::mkdirat(&current.directory, name.as_os_str(), PRIVATE_DIR) {
                Ok(()) => created = last,
                Err(rustix::io::Errno::EXIST) => {}
                Err(errno) => return Err(PathIo::new("create directory", &entry, errno.into())),
            }
            lstat_at(&current.directory, &name, &entry)?.ok_or_else(|| {
                PathIo::new("create directory", &entry, io::ErrorKind::NotFound.into())
            })?
        };
        if entry.starts_with(trusted) && !trusted_owner(stat.st_uid, owner.as_raw(), root_owner) {
            return Err(refused(&entry, "is owned by another user"));
        }
        check_trusted(&current, stat.st_uid, owner, root_owner, trusted)?;
        let file_type = rustix::fs::FileType::from_raw_mode(stat.st_mode);
        if file_type == rustix::fs::FileType::Symlink {
            links += 1;
            if links > MAX_LINKS {
                return Err(PathIo::new(
                    "resolve directory",
                    path,
                    rustix::io::Errno::LOOP.into(),
                ));
            }
            let target = rustix::fs::readlinkat(&current.directory, name.as_os_str(), Vec::new())
                .map_err(|errno| PathIo::new("resolve directory", &entry, errno.into()))?;
            let target = PathBuf::from(OsStr::from_bytes(target.as_bytes()));
            if target.is_absolute() {
                current = Step {
                    directory: root_step
                        .directory
                        .try_clone()
                        .map_err(PathIo::at("open directory", root))?,
                    stat: root_step.stat,
                    path: root.to_path_buf(),
                };
            }
            for component in components(&target).into_iter().rev() {
                pending.push_front(component);
            }
            continue;
        }
        if file_type != rustix::fs::FileType::Directory {
            return Err(not_a_directory(&entry, create));
        }
        let step = open_step(Some(&current.directory), Path::new(&name), &entry)?;
        let opened = rustix::fs::fstat(&step.directory)
            .map_err(|errno| PathIo::new("inspect directory", &entry, errno.into()))?;
        if (opened.st_dev, opened.st_ino) != (stat.st_dev, stat.st_ino) {
            return Err(refused(&entry, "changed while it was being checked"));
        }
        current = step;
    }
    if current.stat.st_uid != owner.as_raw() {
        return Err(refused(path, "not owned by the current user"));
    }
    Ok(OpenedDir {
        directory: current.directory,
        stat: current.stat,
        created,
    })
}

/// The names a walk takes for `path`: normal components and `..`; `/` and `.` are implied.
fn components(path: &Path) -> VecDeque<OsString> {
    path.components()
        .filter_map(|component| match component {
            Component::Normal(name) => Some(name.to_os_string()),
            Component::ParentDir => Some(OsString::from("..")),
            Component::RootDir | Component::CurDir | Component::Prefix(_) => None,
        })
        .collect()
}

/// Opens the directory `name` relative to `parent` (or the absolute `name` without one), without
/// following a link, and reads its status from the descriptor.
fn open_step(parent: Option<&File>, name: &Path, path: &Path) -> Result<Step, PathIo> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let fd = match parent {
        Some(parent) => rustix::fs::openat(parent, name, flags, Mode::empty()),
        None => rustix::fs::open(name, flags, Mode::empty()),
    }
    .map_err(|errno| PathIo::new("open directory", path, errno.into()))?;
    let stat = rustix::fs::fstat(&fd)
        .map_err(|errno| PathIo::new("inspect directory", path, errno.into()))?;
    Ok(Step {
        directory: File::from(fd),
        stat,
        path: path.to_path_buf(),
    })
}

/// The metadata of the entry `name` in `directory`, without following a link; `None` when it is
/// missing.
fn lstat_at(directory: &File, name: &OsStr, path: &Path) -> Result<Option<Stat>, PathIo> {
    match rustix::fs::statat(directory, name, rustix::fs::AtFlags::SYMLINK_NOFOLLOW) {
        Ok(stat) => Ok(Some(stat)),
        Err(rustix::io::Errno::NOENT) => Ok(None),
        Err(errno) => Err(PathIo::new("inspect directory", path, errno.into())),
    }
}

/// Whoever owns the filesystem root already controls everything beneath it. On real hosts that is
/// uid 0, while in a user namespace it is whatever the kernel shows owning `/`.
fn trusted_owner(uid: u32, user: u32, root_owner: u32) -> bool {
    uid == user || uid == root_owner
}

/// Whether a parent and its entered entry satisfy the ownership and writable-parent rules.
fn trusted_parent(
    parent_owner: u32,
    mode: Mode,
    entry_owner: u32,
    user: u32,
    root_owner: u32,
) -> bool {
    trusted_owner(parent_owner, user, root_owner)
        && (!mode.intersects(SHARED_WRITE)
            || (mode.contains(Mode::SVTX) && trusted_owner(entry_owner, user, root_owner)))
}

/// Refuses an untrusted parent; directories outside `trusted` are not inspected.
fn check_trusted(
    step: &Step,
    entry_owner: u32,
    owner: Uid,
    root_owner: u32,
    trusted: &Path,
) -> Result<(), PathIo> {
    if !step.path.starts_with(trusted) {
        return Ok(());
    }
    if !trusted_owner(step.stat.st_uid, owner.as_raw(), root_owner) {
        return Err(refused(&step.path, "is owned by another user"));
    }
    if !trusted_parent(
        step.stat.st_uid,
        Mode::from_raw_mode(step.stat.st_mode),
        entry_owner,
        owner.as_raw(),
        root_owner,
    ) {
        return Err(refused(&step.path, "is writable by group or others"));
    }
    Ok(())
}

/// Sets an opened directory to [`PRIVATE_DIR`] unless it already has that mode.
fn tighten_open_dir(directory: &File, stat: &Stat, path: &Path) -> Result<(), PathIo> {
    if Mode::from_raw_mode(stat.st_mode) != PRIVATE_DIR {
        rustix::fs::fchmod(directory, PRIVATE_DIR)
            .map_err(|errno| PathIo::new("set permissions of directory", path, errno.into()))?;
    }
    Ok(())
}

/// The error for a non-directory entry: a failed creation, or ENOTDIR for an open that creates
/// nothing.
fn not_a_directory(entry: &Path, create: bool) -> PathIo {
    if create {
        PathIo::new(
            "create directory",
            entry,
            io::ErrorKind::AlreadyExists.into(),
        )
    } else {
        PathIo::new("open directory", entry, rustix::io::Errno::NOTDIR.into())
    }
}

/// Builds a refusal for `path` that names the action `use directory`.
fn refused(path: &Path, reason: &'static str) -> PathIo {
    PathIo::new(
        "use directory",
        path,
        io::Error::new(io::ErrorKind::PermissionDenied, reason),
    )
}

/// An opened, verified private directory. Writes remain anchored to it if its path is renamed.
#[derive(Debug)]
pub struct PrivateDir {
    /// Verified directory descriptor.
    directory: File,
    /// Original path, used only in errors.
    path: PathBuf,
}

impl PrivateDir {
    /// Atomically replaces a single file in this directory and syncs the directory.
    ///
    /// # Errors
    /// Returns an error for an invalid name or a failed filesystem operation.
    pub fn write_atomic(
        &self,
        name: impl AsRef<OsStr>,
        contents: &[u8],
        mode: Mode,
    ) -> Result<(), PathIo> {
        self.publish(name.as_ref(), contents, mode, false, || Ok(()))
            .map(|_| ())
    }

    /// Writes a short-lived file in this directory without syncing the file or directory.
    ///
    /// Intended for ephemeral runtime files (such as per-attempt side-channel inputs) that are
    /// read by a child process and deleted immediately after exit, where crash durability is
    /// unnecessary and synchronous `fsync` / `F_FULLFSYNC` would stall the execution hot path.
    ///
    /// # Errors
    /// Returns an error for an invalid name or a failed filesystem operation.
    pub fn write_ephemeral(
        &self,
        name: impl AsRef<OsStr>,
        contents: &[u8],
        mode: Mode,
    ) -> Result<(), PathIo> {
        let name = name.as_ref();
        let path = self.file_path(name, "write")?;
        let flags =
            OFlags::WRONLY | OFlags::CREATE | OFlags::TRUNC | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        let fd = rustix::fs::openat(&self.directory, name, flags, mode)
            .map_err(|error| PathIo::new("create", &path, error.into()))?;
        let mut file = File::from(fd);
        rustix::fs::fchmod(&file, mode)
            .map_err(|error| PathIo::new("set permissions of", &path, error.into()))?;
        file.write_all(contents).map_err(PathIo::at("write", &path))
    }

    /// Atomically replaces a file after checking authority immediately before publication.
    ///
    /// The check runs after the temporary file is synced. If it fails, the temporary file is
    /// removed and its error is returned without changing the destination.
    ///
    /// # Errors
    /// Returns the check's error or a converted error for an invalid name or filesystem failure.
    pub fn write_atomic_checked<E>(
        &self,
        name: impl AsRef<OsStr>,
        contents: &[u8],
        mode: Mode,
        check: impl FnOnce() -> Result<(), E>,
    ) -> Result<(), E>
    where
        E: From<PathIo>,
    {
        self.publish(name.as_ref(), contents, mode, false, check)
            .map(|_| ())
    }

    /// Atomically publishes a file only if absent, returning whether this call won.
    ///
    /// # Errors
    /// Returns an error for an invalid name or a failed filesystem operation.
    pub fn write_new_atomic(
        &self,
        name: impl AsRef<OsStr>,
        contents: &[u8],
        mode: Mode,
    ) -> Result<bool, PathIo> {
        self.publish(name.as_ref(), contents, mode, true, || Ok(()))
    }

    /// Reads a regular file in this directory without following links, or returns `None` if absent.
    ///
    /// # Errors
    /// Returns an error for an invalid name, a non-regular file, or a failed read.
    pub fn read_optional(&self, name: impl AsRef<OsStr>) -> Result<Option<Vec<u8>>, PathIo> {
        let name = name.as_ref();
        let path = self.file_path(name, "read")?;
        let Some(mut file) = self.open_regular(name, &path)? else {
            return Ok(None);
        };
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)
            .map_err(PathIo::at("read", &path))?;
        Ok(Some(bytes))
    }

    /// Checks whether a regular file exists in this directory without following links or reading it.
    ///
    /// # Errors
    /// Returns an error for an invalid name, a non-regular file, or a failed open or inspection.
    pub fn has_file(&self, name: impl AsRef<OsStr>) -> Result<bool, PathIo> {
        let name = name.as_ref();
        let path = self.file_path(name, "read")?;
        Ok(self.open_regular(name, &path)?.is_some())
    }

    fn open_regular(&self, name: &OsStr, path: &Path) -> Result<Option<File>, PathIo> {
        let fd = match rustix::fs::openat(
            &self.directory,
            name,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        ) {
            Ok(fd) => fd,
            Err(rustix::io::Errno::NOENT) => return Ok(None),
            Err(error) => return Err(PathIo::new("read", path, error.into())),
        };
        let stat =
            rustix::fs::fstat(&fd).map_err(|error| PathIo::new("read", path, error.into()))?;
        if rustix::fs::FileType::from_raw_mode(stat.st_mode) != rustix::fs::FileType::RegularFile {
            return Err(PathIo::new(
                "read",
                path,
                io::ErrorKind::InvalidInput.into(),
            ));
        }
        Ok(Some(File::from(fd)))
    }

    /// Removes a file in this directory, succeeding if it is absent.
    /// The directory is synced after removal or confirmed absence before returning success.
    ///
    /// # Errors
    /// Returns an error for an invalid name, a failed removal, or a failed directory sync.
    pub fn remove_optional(&self, name: impl AsRef<OsStr>) -> Result<(), PathIo> {
        let name = name.as_ref();
        let path = self.file_path(name, "remove")?;
        match rustix::fs::unlinkat(&self.directory, name, rustix::fs::AtFlags::empty()) {
            Ok(()) | Err(rustix::io::Errno::NOENT) => self
                .directory
                .sync_all()
                .map_err(PathIo::at("sync directory", &path)),
            Err(error) => Err(PathIo::new("remove", &path, error.into())),
        }
    }

    /// Takes an exclusive lock on a file in this directory, blocking until it is free.
    /// The file is created with mode 0600 when missing; links and non-regular files are refused.
    ///
    /// # Errors
    /// Returns an error for an invalid name, failed open or inspection, non-regular file, or
    /// failed lock operation.
    pub fn lock(&self, name: impl AsRef<OsStr>) -> Result<crate::FileLock, PathIo> {
        let name = name.as_ref();
        let path = self.file_path(name, "open lock file")?;
        let file = self.open_lock_file(name, &path)?;
        crate::FileLock::exclusive_blocking_on(file, &path)
    }

    /// Attempts an exclusive lock without blocking; returns `None` when it is held.
    /// The file is created with mode 0600 when missing; links and non-regular files are refused.
    ///
    /// # Errors
    /// Returns an error for an invalid name, failed open or inspection, or failed lock operation.
    pub fn try_lock(&self, name: impl AsRef<OsStr>) -> Result<Option<crate::FileLock>, PathIo> {
        let name = name.as_ref();
        let path = self.file_path(name, "open lock file")?;
        let file = self.open_lock_file(name, &path)?;
        crate::FileLock::try_exclusive_on(file, &path)
    }

    fn open_lock_file(&self, name: &OsStr, path: &Path) -> Result<File, PathIo> {
        let fd = rustix::fs::openat(
            &self.directory,
            name,
            OFlags::WRONLY | OFlags::CREATE | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            PRIVATE_FILE,
        )
        .map_err(|error| PathIo::new("open lock file", path, error.into()))?;
        let stat = rustix::fs::fstat(&fd)
            .map_err(|error| PathIo::new("open lock file", path, error.into()))?;
        if rustix::fs::FileType::from_raw_mode(stat.st_mode) != rustix::fs::FileType::RegularFile {
            return Err(PathIo::new(
                "open lock file",
                path,
                io::ErrorKind::InvalidInput.into(),
            ));
        }
        Ok(File::from(fd))
    }

    /// Validates a single file name and constructs its diagnostic path.
    fn file_path(&self, name: &OsStr, action: &'static str) -> Result<PathBuf, PathIo> {
        let path = self.path.join(name);
        let mut components = Path::new(name).components();
        if !matches!(
            (components.next(), components.next()),
            (Some(Component::Normal(_)), None)
        ) || name.as_bytes().contains(&b'/')
        {
            return Err(PathIo::new(
                action,
                &path,
                io::ErrorKind::InvalidInput.into(),
            ));
        }
        Ok(path)
    }

    /// Writes a temporary file and publishes it relative to the verified descriptor.
    fn publish<E>(
        &self,
        name: &OsStr,
        contents: &[u8],
        mode: Mode,
        new: bool,
        check: impl FnOnce() -> Result<(), E>,
    ) -> Result<bool, E>
    where
        E: From<PathIo>,
    {
        let path = self.file_path(name, "write")?;
        publish_at(&self.directory, name, &path, contents, mode, new, check)
    }
}

/// Publishes bytes relative to an opened directory, naming `error_path` on failure.
fn publish_at<E>(
    directory: &File,
    name: &OsStr,
    error_path: &Path,
    contents: &[u8],
    mode: Mode,
    new: bool,
    check: impl FnOnce() -> Result<(), E>,
) -> Result<bool, E>
where
    E: From<PathIo>,
{
    static NEXT_TEMP: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let (temporary, mut file) = loop {
        let n = NEXT_TEMP.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let temporary = format!(".gang-{}-{n}", std::process::id());
        if OsStr::new(&temporary) == name {
            continue;
        }
        let flags =
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC;
        match rustix::fs::openat(directory, temporary.as_str(), flags, mode) {
            Ok(fd) => break (temporary, File::from(fd)),
            Err(rustix::io::Errno::EXIST) => {}
            Err(error) => {
                return Err(
                    PathIo::new("create temporary file for", error_path, error.into()).into(),
                );
            }
        }
    };
    let mut renamed = false;
    let result: Result<bool, E> = (|| {
        rustix::fs::fchmod(&file, mode)
            .map_err(|error| PathIo::new("set permissions of", error_path, error.into()))?;
        file.write_all(contents)
            .map_err(PathIo::at("write", error_path))?;
        file.sync_all().map_err(PathIo::at("sync", error_path))?;
        check()?;
        if new {
            match rustix::fs::linkat(
                directory,
                temporary.as_str(),
                directory,
                name,
                rustix::fs::AtFlags::empty(),
            ) {
                Ok(()) => {}
                Err(rustix::io::Errno::EXIST) => return Ok(false),
                Err(error) => return Err(PathIo::new("publish", error_path, error.into()).into()),
            }
        } else {
            rustix::fs::renameat(directory, temporary.as_str(), directory, name)
                .map_err(|error| PathIo::new("replace", error_path, error.into()))?;
            renamed = true;
        }
        Ok(true)
    })();
    if !renamed {
        let _ = rustix::fs::unlinkat(directory, temporary.as_str(), rustix::fs::AtFlags::empty());
    }
    if matches!(result, Ok(true)) {
        directory
            .sync_all()
            .map_err(PathIo::at("sync directory", error_path))?;
    }
    result
}

/// Replaces the file at `path` with `contents`, created with permissions `mode`.
///
/// The bytes are written to a temporary file in the same directory, synced, and renamed over
/// `path`, so readers see either the old file or the complete new one. The temporary file is
/// removed on failure. The file and its parent directory are fsynced.
///
/// # Errors
///
/// Returns an error when the temporary file cannot be created in the parent directory, when its
/// permissions cannot be set, when the contents cannot be written or synced, or when the rename
/// fails. Every error names `path`.
pub fn write_atomic(path: &Path, contents: &[u8], mode: Mode) -> Result<(), PathIo> {
    let (directory, name) = open_parent(path, "create temporary file for")?;
    publish_at(&directory, name, path, contents, mode, false, || Ok(())).map(|_| ())
}

/// Opens a path's parent for the path-based helpers; every error names `path` and `action`.
fn open_parent<'a>(path: &'a Path, action: &'static str) -> Result<(File, &'a OsStr), PathIo> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let name = path
        .file_name()
        .ok_or_else(|| PathIo::new(action, path, io::ErrorKind::InvalidInput.into()))?;
    let fd = rustix::fs::open(
        parent,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map_err(|error| PathIo::new(action, path, error.into()))?;
    Ok((File::from(fd), name))
}

/// Publishes `contents` at `path` only if nothing is there yet, created with permissions `mode`.
///
/// The bytes go to a temporary file in the same directory, are synced, and are then hard-linked
/// to `path`. The link never overwrites, so the first creator wins and any other caller must
/// re-read the winner's file. This is atomic across processes. The temporary file is removed in
/// every outcome. The file and parent directory are fsynced; the parent is not created.
///
/// Returns `Ok(true)` when this call published the file and `Ok(false)` when a file already
/// existed at `path`; in that case nothing is replaced.
///
/// # Errors
///
/// Returns an error when the temporary file cannot be created in the parent directory, when its
/// permissions cannot be set, when the contents cannot be written or synced, or when publishing
/// fails for any reason other than `path` already existing. Every error names `path`.
pub fn write_new_atomic(path: &Path, contents: &[u8], mode: Mode) -> Result<bool, PathIo> {
    let (directory, name) = open_parent(path, "create temporary file for")?;
    publish_at(&directory, name, path, contents, mode, true, || Ok(()))
}

/// Reads the file at `path`, or returns `None` when it does not exist.
///
/// # Errors
///
/// Returns an error for any read failure other than the file being absent.
pub fn read_optional(path: &Path) -> Result<Option<Vec<u8>>, PathIo> {
    absent_as_none(fs::read(path), "read", path)
}

/// Reads the UTF-8 file at `path`, or returns `None` when it does not exist.
///
/// # Errors
///
/// Returns an error for any read failure other than the file being absent, including contents
/// that are not valid UTF-8 (kind [`io::ErrorKind::InvalidData`]).
pub fn read_to_string_optional(path: &Path) -> Result<Option<String>, PathIo> {
    absent_as_none(fs::read_to_string(path), "read", path)
}

/// Removes the file at `path`; a file that does not exist is not an error.
///
/// # Errors
///
/// Returns an error for any removal failure other than the file being absent, such as when
/// `path` is a directory.
pub fn remove_optional(path: &Path) -> Result<(), PathIo> {
    absent_as_none(fs::remove_file(path), "remove", path).map(|_| ())
}

/// The size of a filesystem.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Space {
    /// Total size of the filesystem's data blocks.
    pub total: Bytes,
    /// Size of the blocks available to an unprivileged user.
    pub available: Bytes,
}

/// Returns the size of the filesystem that holds `path`.
///
/// `available` counts only the blocks an unprivileged user may use, so it can be smaller than
/// the free space that the superuser can see.
///
/// # Errors
///
/// Returns an error when the filesystem cannot be queried, such as when `path` does not exist.
pub fn space(path: &Path) -> Result<Space, PathIo> {
    let stat =
        rustix::fs::statvfs(path).map_err(|errno| PathIo::new("statvfs", path, errno.into()))?;
    Ok(Space {
        total: Bytes::new(stat.f_blocks.saturating_mul(stat.f_frsize)),
        available: Bytes::new(stat.f_bavail.saturating_mul(stat.f_frsize)),
    })
}

/// Size of the units `st_blocks` counts in: 512 bytes on every Unix.
const BLOCK_BYTES: u64 = 512;

/// Returns the bytes allocated to the regular files under `path`.
///
/// Each file counts its allocated blocks once, even when it has multiple hard links under `path`,
/// so a sparse file counts only the blocks it holds. Symbolic links are never followed and never
/// counted. A `path` that does not exist holds no files and is `0` bytes.
///
/// # Errors
///
/// Returns a [`PathIo`] naming the path that cannot be read.
pub fn usage(path: &Path) -> Result<Bytes, PathIo> {
    match absent_as_none(fs::symlink_metadata(path), "inspect", path)? {
        Some(metadata) => Ok(Bytes::new(allocated_under(path, &metadata)?)),
        None => Ok(Bytes::new(0)),
    }
}

/// Sums the allocated bytes under `path`, whose own metadata is `metadata`, without following
/// symbolic links.
fn allocated_under(path: &Path, metadata: &fs::Metadata) -> Result<u64, PathIo> {
    if metadata.is_file() {
        return Ok(metadata.blocks().saturating_mul(BLOCK_BYTES));
    }
    if !metadata.is_dir() {
        return Ok(0);
    }
    let mut total = 0_u64;
    let mut directories = vec![path.to_path_buf()];
    let mut seen = HashSet::new();
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(&directory).map_err(PathIo::at("read directory", &directory))? {
            let entry = entry.map_err(PathIo::at("read directory", &directory))?;
            let file_type = entry
                .file_type()
                .map_err(|err| PathIo::new("inspect", &entry.path(), err))?;
            if file_type.is_dir() {
                directories.push(entry.path());
            } else if file_type.is_file() {
                let metadata = entry
                    .metadata()
                    .map_err(|err| PathIo::new("inspect", &entry.path(), err))?;
                if metadata.nlink() <= 1 || seen.insert((metadata.dev(), metadata.ino())) {
                    total = total.saturating_add(metadata.blocks().saturating_mul(BLOCK_BYTES));
                }
            }
        }
    }
    Ok(total)
}

/// Maps a missing file to `None` and any other failure to a [`PathIo`] named `action`.
fn absent_as_none<T>(
    result: io::Result<T>,
    action: &'static str,
    path: &Path,
) -> Result<Option<T>, PathIo> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(source) if source.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(source) => Err(PathIo::new(action, path, source)),
    }
}

/// Creates a FIFO at `path` with mode 0600 (owner read and write; the umask can only clear bits).
///
/// # Errors
///
/// Returns [`PathIo`] when it cannot be created, for example because `path` exists.
pub fn create_private_fifo(path: &Path) -> Result<(), PathIo> {
    let c = CString::new(path.as_os_str().as_bytes()).map_err(|error| {
        PathIo::new(
            "create fifo",
            path,
            io::Error::new(io::ErrorKind::InvalidInput, error),
        )
    })?;
    crate::sys::mkfifo(&c, PRIVATE_FILE).map_err(PathIo::at("create fifo", path))
}

/// Removes `path` and its contents; a missing directory is not an error.
///
/// No link is followed: a link at `path` or beneath it is removed itself. A directory the
/// effective user owns is given owner access before its contents are removed, so trees left
/// read-only, search-only, or inaccessible are removed too. A directory its owner can neither read
/// nor search is first pinned by a descriptor that grants no access: on Linux it is changed
/// through that descriptor's `/proc/self/fd` entry, after `/proc` is checked to be a procfs.
/// macOS cannot pin such a directory, so removal stops there and leaves it and its contents
/// untouched.
///
/// # Errors
///
/// Returns an error for any removal failure other than the directory being absent: when `path`
/// is not a directory or a link, when a directory beneath it belongs to another user and denies
/// access, or, on macOS, when a directory beneath it can be neither read nor searched by its
/// owner. Every error names the entry that failed.
pub fn remove_dir_optional(path: &Path) -> Result<(), PathIo> {
    let (parent, name) = match open_parent(path, REMOVE_DIRECTORY) {
        Ok(opened) => opened,
        Err(error) if error.source.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    let Some(stat) = lstat_at(&parent, name, path)? else {
        return Ok(());
    };
    match rustix::fs::FileType::from_raw_mode(stat.st_mode) {
        rustix::fs::FileType::Directory => remove_tree(&parent, name, path),
        rustix::fs::FileType::Symlink => remove_file_at(&parent, name, path),
        _ => Err(PathIo::new(
            REMOVE_DIRECTORY,
            path,
            rustix::io::Errno::NOTDIR.into(),
        )),
    }
}

/// The action errors removing a directory name.
const REMOVE_DIRECTORY: &str = "remove directory";

/// A directory being emptied: its descriptor, its name in its parent, its path for errors, and
/// the entries still to remove.
struct Emptying {
    directory: File,
    name: OsString,
    path: PathBuf,
    entries: Vec<(OsString, rustix::fs::FileType)>,
}

/// Removes the directory `name` in `parent` and everything beneath it, depth first, keeping the
/// open directories on a stack rather than recursing so a deep tree cannot exhaust the call stack.
fn remove_tree(parent: &File, name: &OsStr, path: &Path) -> Result<(), PathIo> {
    let mut opener = Opener::default();
    let root = match open_for_removal(parent, name, path.to_path_buf(), &mut opener) {
        Ok(root) => root,
        Err(error) if error.source.kind() == io::ErrorKind::NotFound && error.path == path => {
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    let mut stack = vec![root];
    while let Some(top) = stack.last_mut() {
        if let Some((entry, file_type)) = top.entries.pop() {
            if let Some(child) = remove_entry(top, &entry, file_type, &mut opener)? {
                stack.push(child);
            }
        } else if let Some(emptied) = stack.pop() {
            let above = stack.last().map_or(parent, |above| &above.directory);
            match rustix::fs::unlinkat(above, &emptied.name, rustix::fs::AtFlags::REMOVEDIR) {
                Ok(()) | Err(rustix::io::Errno::NOENT) => {}
                Err(errno) => {
                    return Err(PathIo::new(REMOVE_DIRECTORY, &emptied.path, errno.into()));
                }
            }
        }
    }
    Ok(())
}

/// Removes the entry `name` of `parent` unless it is a directory, which is opened and returned to
/// be emptied.
fn remove_entry(
    parent: &Emptying,
    name: &OsStr,
    file_type: rustix::fs::FileType,
    opener: &mut Opener,
) -> Result<Option<Emptying>, PathIo> {
    let file_type = match file_type {
        rustix::fs::FileType::Unknown => {
            match lstat_at(&parent.directory, name, &parent.path.join(name))? {
                Some(stat) => rustix::fs::FileType::from_raw_mode(stat.st_mode),
                None => return Ok(None),
            }
        }
        known => known,
    };
    if file_type == rustix::fs::FileType::Directory {
        return match open_for_removal(&parent.directory, name, parent.path.join(name), opener) {
            Ok(child) => Ok(Some(child)),
            Err(error)
                if error.source.kind() == io::ErrorKind::NotFound
                    && error.path == parent.path.join(name) =>
            {
                Ok(None)
            }
            Err(error) => Err(error),
        };
    }
    match rustix::fs::unlinkat(&parent.directory, name, rustix::fs::AtFlags::empty()) {
        Ok(()) | Err(rustix::io::Errno::NOENT) => Ok(None),
        Err(errno) => Err(PathIo::new("remove", &parent.path.join(name), errno.into())),
    }
}

/// Removes the non-directory entry `name` of `directory`, which `path` names.
fn remove_file_at(directory: &File, name: &OsStr, path: &Path) -> Result<(), PathIo> {
    match rustix::fs::unlinkat(directory, name, rustix::fs::AtFlags::empty()) {
        Ok(()) | Err(rustix::io::Errno::NOENT) => Ok(()),
        Err(errno) => Err(PathIo::new("remove", path, errno.into())),
    }
}

/// What opening directories for removal keeps between directories: on Linux, the trusted
/// `/proc/self/fd`, opened at the first directory its owner can neither read nor search.
#[derive(Default)]
struct Opener {
    /// `/proc/self/fd`, opened on first use.
    #[cfg(target_os = "linux")]
    proc_self_fd: Option<File>,
}

#[cfg(target_os = "linux")]
impl Opener {
    /// The trusted `/proc/self/fd`, opened on first use.
    fn proc_self_fd(&mut self) -> Result<&File, PathIo> {
        let descriptors = match self.proc_self_fd.take() {
            Some(descriptors) => descriptors,
            None => open_proc_self_fd()?,
        };
        Ok(self.proc_self_fd.insert(descriptors))
    }
}

/// Opens the directory `name` in `parent`, which `path` names, without following a link, gives
/// it owner access when the effective user owns it, and reads its entries.
fn open_for_removal(
    parent: &File,
    name: &OsStr,
    path: PathBuf,
    opener: &mut Opener,
) -> Result<Emptying, PathIo> {
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let directory = match rustix::fs::openat(parent, name, flags, Mode::empty()) {
        Ok(fd) => File::from(fd),
        Err(rustix::io::Errno::ACCESS) => open_sealed(parent, name, &path, opener)?,
        Err(errno) => return Err(PathIo::new(REMOVE_DIRECTORY, &path, errno.into())),
    };
    grant_owner_access(&directory, &path)?;
    let entries = read_entries(&directory, &path)?;
    Ok(Emptying {
        directory,
        name: name.to_os_string(),
        path,
        entries,
    })
}

/// Opens an owned directory its owner cannot read: pins it with a descriptor that grants no
/// access, changes its mode through the pin's `/proc/self/fd` entry, and reopens the pin.
#[cfg(target_os = "linux")]
fn open_sealed(
    parent: &File,
    name: &OsStr,
    path: &Path,
    opener: &mut Opener,
) -> Result<File, PathIo> {
    let flags = OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let pinned = rustix::fs::openat(parent, name, flags, Mode::empty())
        .map(File::from)
        .map_err(|errno| PathIo::new(REMOVE_DIRECTORY, path, errno.into()))?;
    let stat = rustix::fs::fstat(&pinned)
        .map_err(|errno| PathIo::new("inspect directory", path, errno.into()))?;
    if !owned(&stat) {
        return Err(PathIo::new(
            REMOVE_DIRECTORY,
            path,
            rustix::io::Errno::ACCESS.into(),
        ));
    }
    rustix::fs::chmodat(
        opener.proc_self_fd()?,
        rustix::path::DecInt::from_fd(&pinned),
        PRIVATE_DIR,
        rustix::fs::AtFlags::empty(),
    )
    .map_err(|errno| PathIo::new("set permissions of directory", path, errno.into()))?;
    reopen(&pinned, path)
}

/// Opens an owned directory its owner cannot read but can search: pins it for search only,
/// gives it owner access through the pin, and reopens the pin. A directory its owner cannot
/// search either cannot be pinned and is refused. macOS keeps no state between directories.
#[cfg(target_os = "macos")]
fn open_sealed(
    parent: &File,
    name: &OsStr,
    path: &Path,
    _opener: &mut Opener,
) -> Result<File, PathIo> {
    // rustix names no `O_SEARCH`; its flags pass unnamed bits through to `openat`.
    let search = OFlags::from_bits_retain(libc::O_SEARCH.cast_unsigned());
    let pinned = rustix::fs::openat(
        parent,
        name,
        search | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(File::from)
    .map_err(|errno| PathIo::new(REMOVE_DIRECTORY, path, errno.into()))?;
    grant_owner_access(&pinned, path)?;
    reopen(&pinned, path)
}

/// Opens `/proc/self/fd`, whose entries name this process's descriptors, refusing anything that
/// is not a procfs.
#[cfg(target_os = "linux")]
fn open_proc_self_fd() -> Result<File, PathIo> {
    let proc_path = Path::new("/proc");
    let path = Path::new("/proc/self/fd");
    let proc = rustix::fs::open(
        proc_path,
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(File::from)
    .map_err(|errno| PathIo::new("open directory", proc_path, errno.into()))?;
    require_procfs(&proc, proc_path)?;
    let descriptors = rustix::fs::openat(
        &proc,
        "self/fd",
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(File::from)
    .map_err(|errno| PathIo::new("open directory", path, errno.into()))?;
    require_procfs(&descriptors, path)?;
    Ok(descriptors)
}

/// Refuses an opened directory that is not on a procfs.
#[cfg(target_os = "linux")]
fn require_procfs(directory: &File, path: &Path) -> Result<(), PathIo> {
    let filesystem = rustix::fs::fstatfs(directory)
        .map_err(|errno| PathIo::new("inspect directory", path, errno.into()))?;
    if filesystem.f_type == rustix::fs::PROC_SUPER_MAGIC {
        Ok(())
    } else {
        Err(refused(path, "is not a procfs"))
    }
}

/// Opens the directory `pinned` refers to for reading, through the descriptor rather than a name.
fn reopen(pinned: &File, path: &Path) -> Result<File, PathIo> {
    rustix::fs::openat(
        pinned,
        ".",
        OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
        Mode::empty(),
    )
    .map(File::from)
    .map_err(|errno| PathIo::new(REMOVE_DIRECTORY, path, errno.into()))
}

/// Gives an opened directory the effective user owns owner access, so its entries can be listed
/// and removed. Other directories are left unchanged.
fn grant_owner_access(directory: &File, path: &Path) -> Result<(), PathIo> {
    let stat = rustix::fs::fstat(directory)
        .map_err(|errno| PathIo::new("inspect directory", path, errno.into()))?;
    if rustix::fs::FileType::from_raw_mode(stat.st_mode) != rustix::fs::FileType::Directory {
        return Err(PathIo::new(
            "inspect directory",
            path,
            rustix::io::Errno::NOTDIR.into(),
        ));
    }
    if !owned(&stat) || Mode::from_raw_mode(stat.st_mode).contains(Mode::RWXU) {
        return Ok(());
    }
    rustix::fs::fchmod(directory, PRIVATE_DIR)
        .map_err(|errno| PathIo::new("set permissions of directory", path, errno.into()))
}

/// Whether the effective user owns the file `stat` describes.
fn owned(stat: &Stat) -> bool {
    stat.st_uid == rustix::process::geteuid().as_raw()
}

/// The entries of an opened directory other than `.` and `..`, all read before any is removed.
fn read_entries(
    directory: &File,
    path: &Path,
) -> Result<Vec<(OsString, rustix::fs::FileType)>, PathIo> {
    let read_error = |errno: rustix::io::Errno| PathIo::new("read directory", path, errno.into());
    let mut entries = Vec::new();
    for entry in rustix::fs::Dir::read_from(directory).map_err(read_error)? {
        let entry = entry.map_err(read_error)?;
        let name = entry.file_name().to_bytes();
        if name != b"." && name != b".." {
            entries.push((OsStr::from_bytes(name).to_os_string(), entry.file_type()));
        }
    }
    Ok(entries)
}

/// Atomically replaces the file or symlink at `path` with a symlink to `target`.
///
/// A sibling named `.<file name>.gang-link-<pid>` is created and renamed over `path`.
/// An existing staging entry is not removed or overwritten. A staging link created by this
/// call is removed on rename failure.
///
/// # Errors
///
/// Returns an error if `path` has no file name, the staging link cannot be created, or the
/// rename fails. Every error names `path`.
pub fn replace_symlink(target: &Path, path: &Path) -> Result<(), PathIo> {
    let name = path.file_name().ok_or_else(|| {
        PathIo::new(
            "create symlink",
            path,
            io::Error::new(io::ErrorKind::InvalidInput, "path has no file name"),
        )
    })?;
    let mut temporary_name = std::ffi::OsString::from(".");
    temporary_name.push(name);
    temporary_name.push(format!(".gang-link-{}", std::process::id()));
    let temporary = path.with_file_name(temporary_name);
    std::os::unix::fs::symlink(target, &temporary).map_err(PathIo::at("create symlink", path))?;
    let result = fs::rename(&temporary, path).map_err(PathIo::at("rename file", path));
    if result.is_err() {
        // Preserve the rename error if cleanup also fails.
        let _ = fs::remove_file(&temporary);
    }
    result
}

#[cfg(test)]
mod tests {
    use std::fs::Permissions;
    use std::fs::{self, DirBuilder};
    use std::io;
    use std::io::ErrorKind;
    use std::os::unix::fs::{DirBuilderExt, MetadataExt, PermissionsExt};
    use std::path::Path;

    use gang_testkit::TestResult;

    use super::*;

    fn mode_of(path: &Path) -> io::Result<u32> {
        Ok(fs::metadata(path)?.permissions().mode() & 0o777)
    }

    #[test]
    fn remove_tree_accepts_a_missing_directory() -> TestResult {
        let root = tempfile::tempdir()?;
        let parent = File::open(root.path())?;
        let path = root.path().join("missing");
        remove_tree(&parent, OsStr::new("missing"), &path)?;
        Ok(())
    }

    #[test]
    fn remove_entry_accepts_a_directory_removed_after_enumeration() -> TestResult {
        let root = tempfile::tempdir()?;
        let child = root.path().join("child");
        fs::create_dir(&child)?;
        let directory = File::open(root.path())?;
        let mut parent = Emptying {
            entries: read_entries(&directory, root.path())?,
            directory,
            name: OsString::new(),
            path: root.path().to_path_buf(),
        };
        let (name, file_type) = parent.entries.pop().expect("captured child");
        assert_eq!(file_type, rustix::fs::FileType::Directory);
        fs::remove_dir(&child)?;
        assert!(remove_entry(&parent, &name, file_type, &mut Opener::default())?.is_none());
        Ok(())
    }

    #[test]
    fn grant_owner_access_refuses_regular_files() -> TestResult {
        let root = tempfile::tempdir()?;
        let path = root.path().join("file");
        let file = File::create(&path)?;
        fs::set_permissions(&path, Permissions::from_mode(0o100))?;

        let error = grant_owner_access(&file, &path).expect_err("regular files must be refused");
        assert_eq!(error.action, "inspect directory");
        assert_eq!(
            error.source.raw_os_error(),
            Some(rustix::io::Errno::NOTDIR.raw_os_error())
        );
        assert_eq!(mode_of(&path)?, 0o100);
        Ok(())
    }

    /// Writable parents are refused without attributing the refusal to a link.
    #[test]
    fn refusals_do_not_blame_a_missing_link() -> TestResult {
        if rustix::process::geteuid().as_raw() == 0 {
            return Ok(());
        }
        let root = tempfile::tempdir()?;
        let trusted = fs::canonicalize(root.path())?;
        let shared = trusted.join("shared");
        fs::create_dir(&shared)?;
        fs::set_permissions(&shared, Permissions::from_mode(0o777))?;
        let error = ensure_private_dir_as(
            &shared.join("private"),
            rustix::process::geteuid(),
            &trusted,
        )
        .expect_err("a writable parent must be refused");
        assert_eq!(error.kind(), ErrorKind::PermissionDenied);
        assert_eq!(error.path, shared);
        assert!(
            !error.source.to_string().contains("symbolic link"),
            "a refusal must not blame a link that does not exist: {}",
            error.source
        );
        Ok(())
    }

    /// Opening a missing private directory does not create any components.
    #[test]
    fn open_private_dir_creates_nothing() -> TestResult {
        let root = tempfile::tempdir()?;
        let parent = root.path().join("a");
        assert!(
            open_private_dir(&parent.join("b"))?.is_none(),
            "a missing private directory must return None"
        );
        assert!(!parent.exists(), "opening must not create a missing parent");
        Ok(())
    }

    /// Opening an existing private directory refuses a writable parent.
    #[test]
    fn open_private_dir_refuses_a_writable_parent() -> TestResult {
        if rustix::process::geteuid().as_raw() == 0 {
            return Ok(());
        }
        let root = tempfile::tempdir()?;
        let trusted = fs::canonicalize(root.path())?;
        let shared = trusted.join("shared");
        let private = shared.join("gang");
        fs::create_dir(&shared)?;
        fs::create_dir(&private)?;
        fs::set_permissions(&private, Permissions::from_mode(0o700))?;
        fs::set_permissions(&shared, Permissions::from_mode(0o777))?;
        let error = open_private_dir_as(&private, rustix::process::geteuid(), &trusted)
            .expect_err("a writable parent must be refused");
        assert_eq!(error.kind(), ErrorKind::PermissionDenied);
        assert_eq!(error.path, shared);
        Ok(())
    }

    /// Opening a writable leaf refuses it without changing its permissions.
    #[test]
    fn open_private_dir_refuses_a_writable_leaf() -> TestResult {
        if rustix::process::geteuid().as_raw() == 0 {
            return Ok(());
        }
        let root = tempfile::tempdir()?;
        let trusted = fs::canonicalize(root.path())?;
        let leaf = trusted.join("gang");
        fs::create_dir(&leaf)?;
        fs::set_permissions(&leaf, Permissions::from_mode(0o777))?;
        let error = open_private_dir_as(&leaf, rustix::process::geteuid(), &trusted)
            .expect_err("a writable leaf must be refused");
        assert_eq!(error.kind(), ErrorKind::PermissionDenied);
        assert_eq!(error.path, leaf);
        assert_eq!(mode_of(&leaf)?, 0o777, "a refused leaf must not be changed");
        Ok(())
    }

    /// Ensuring a writable leaf refuses it without changing its permissions.
    #[test]
    fn ensure_private_dir_refuses_a_writable_leaf() -> TestResult {
        if rustix::process::geteuid().as_raw() == 0 {
            return Ok(());
        }
        let root = tempfile::tempdir()?;
        let trusted = fs::canonicalize(root.path())?;
        let leaf = trusted.join("gang");
        fs::create_dir(&leaf)?;
        fs::set_permissions(&leaf, Permissions::from_mode(0o775))?;
        let error = ensure_private_dir_as(&leaf, rustix::process::geteuid(), &trusted)
            .expect_err("a writable leaf must be refused");
        assert_eq!(error.kind(), ErrorKind::PermissionDenied);
        assert_eq!(error.path, leaf);
        assert_eq!(mode_of(&leaf)?, 0o775, "a refused leaf must not be changed");
        Ok(())
    }

    /// Opening a non-writable leaf leaves its existing mode unchanged.
    #[test]
    fn open_private_dir_leaves_the_mode_unchanged() -> TestResult {
        let root = tempfile::tempdir()?;
        let trusted = fs::canonicalize(root.path())?;
        let leaf = trusted.join("gang");
        fs::create_dir(&leaf)?;
        fs::set_permissions(&leaf, Permissions::from_mode(0o755))?;
        open_private_dir_as(&leaf, rustix::process::geteuid(), &trusted)?
            .expect("existing directory");
        assert_eq!(
            mode_of(&leaf)?,
            0o755,
            "opening must not change the directory"
        );
        Ok(())
    }

    /// Opening a file as a private directory reports a non-directory error.
    #[test]
    fn open_private_dir_reports_a_file_as_not_a_directory() -> TestResult {
        let root = tempfile::tempdir()?;
        let trusted = fs::canonicalize(root.path())?;
        fs::write(trusted.join("gang"), b"x")?;
        let error =
            open_private_dir_as(&trusted.join("gang"), rustix::process::geteuid(), &trusted)
                .expect_err("a file is not a directory");
        assert_eq!(
            (error.action, error.source.raw_os_error()),
            (
                "open directory",
                Some(rustix::io::Errno::NOTDIR.raw_os_error())
            )
        );
        Ok(())
    }

    /// Reads through a capability do not follow links.
    #[test]
    fn private_dir_read_refuses_a_symbolic_link() -> TestResult {
        let root = tempfile::tempdir()?;
        let private = root.path().join("private");
        let cap = ensure_private_dir(&private)?;
        let outside = root.path().join("outside");
        fs::write(&outside, b"secret")?;
        std::os::unix::fs::symlink(&outside, private.join("link"))?;
        let error = cap
            .read_optional("link")
            .expect_err("a link inside the directory must be refused");
        assert_eq!(error.path, private.join("link"));
        assert_eq!(
            error.source.raw_os_error(),
            Some(rustix::io::Errno::LOOP.raw_os_error())
        );
        Ok(())
    }

    /// Reads reject a FIFO without waiting for a writer.
    #[test]
    fn private_dir_read_refuses_a_fifo_without_blocking() -> TestResult {
        let root = tempfile::tempdir()?;
        let private = root.path().join("private");
        let cap = ensure_private_dir(&private)?;
        create_private_fifo(&private.join("fifo"))?;
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(cap.read_optional("fifo").map(|_| ()));
        });
        let error = rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("reading a FIFO must not block")
            .expect_err("a FIFO must be refused");
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(error.path, private.join("fifo"));
        Ok(())
    }

    /// Locking a FIFO fails without waiting for a reader.
    #[test]
    fn private_dir_lock_refuses_a_fifo_without_blocking() -> TestResult {
        let root = tempfile::tempdir()?;
        let private = root.path().join("private");
        let cap = ensure_private_dir(&private)?;
        create_private_fifo(&private.join("lock"))?;
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(cap.lock("lock").map(drop));
        });
        rx.recv_timeout(std::time::Duration::from_secs(5))
            .expect("locking a FIFO must not block")
            .expect_err("a FIFO lock file must be refused");
        Ok(())
    }

    /// Locking a FIFO with a reader still refuses the non-regular file.
    #[test]
    fn private_dir_lock_refuses_a_fifo_with_a_reader() -> TestResult {
        let root = tempfile::tempdir()?;
        let private = root.path().join("private");
        let cap = ensure_private_dir(&private)?;
        let path = private.join("lock");
        create_private_fifo(&path)?;
        let _reader = rustix::fs::open(
            &path,
            OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
        let error = cap
            .lock("lock")
            .expect_err("a FIFO lock file must be refused");
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(error.action, "open lock file");
        assert_eq!(error.path, path);
        Ok(())
    }

    /// Removing a file through a capability also succeeds when it is already absent.
    #[test]
    fn private_dir_remove_optional_removes_and_ignores_absent() -> TestResult {
        let root = tempfile::tempdir()?;
        let private = root.path().join("private");
        let cap = ensure_private_dir(&private)?;
        fs::write(private.join("file"), b"data")?;
        cap.remove_optional("file")?;
        assert!(!private.join("file").exists(), "the file must be removed");
        cap.remove_optional("file")?;
        Ok(())
    }

    /// Lock files cannot be opened through symbolic links.
    #[test]
    fn private_dir_lock_refuses_a_symbolic_link() -> TestResult {
        let root = tempfile::tempdir()?;
        let private = root.path().join("private");
        let cap = ensure_private_dir(&private)?;
        let outside = root.path().join("elsewhere");
        std::os::unix::fs::symlink(&outside, private.join("lock"))?;
        let error = cap.lock("lock").expect_err("a lock link must be refused");
        assert_eq!(error.path, private.join("lock"));
        assert!(!outside.exists(), "locking must not create the link target");
        Ok(())
    }

    /// Path-based writes preserve a bare relative path in errors.
    #[test]
    fn write_atomic_names_a_bare_relative_path_in_errors() -> TestResult {
        let dir = tempfile::Builder::new().tempdir_in(".")?;
        let name = PathBuf::from(dir.path().file_name().expect("name"));
        fs::write(dir.path().join("child"), b"data")?;
        let error = write_atomic(&name, b"x", PRIVATE_FILE)
            .expect_err("replacing a non-empty directory fails");
        assert_eq!(error.path, name, "errors must name the given path");
        Ok(())
    }

    #[test]
    fn trusted_owner_uses_the_observed_root_owner() {
        assert!(!trusted_owner(65534, 1000, 0));
        assert!(trusted_owner(65534, 1000, 65534));
        assert!(trusted_owner(1000, 1000, 65534));
        assert!(!trusted_owner(0, 1000, 65534));
    }

    #[test]
    fn trusted_parent_enforces_sticky_and_entry_ownership() {
        let sticky = Mode::from_bits_retain(0o1777);
        assert!(trusted_parent(65534, sticky, 1000, 1000, 65534));
        assert!(trusted_parent(65534, sticky, 65534, 1000, 65534));
        assert!(!trusted_parent(65534, sticky, 2000, 1000, 65534));
        assert!(!trusted_parent(
            65534,
            Mode::from_bits_retain(0o0775),
            1000,
            1000,
            65534
        ));
        assert!(!trusted_parent(
            2000,
            Mode::from_bits_retain(0o0755),
            1000,
            1000,
            65534
        ));
    }

    #[test]
    fn ensure_private_dir_creates_nested_directories_as_private() -> TestResult {
        let root = tempfile::tempdir()?;
        let outer = root.path().join("outer");
        let inner = outer.join("inner");

        ensure_private_dir(&inner)?;

        assert_eq!(mode_of(&outer)?, 0o700);
        assert_eq!(mode_of(&inner)?, 0o700);
        Ok(())
    }

    #[test]
    fn ensure_private_dir_tightens_an_existing_directory_and_keeps_its_contents() -> TestResult {
        let root = tempfile::tempdir()?;
        let dir = root.path().join("existing");
        fs::create_dir(&dir)?;
        fs::set_permissions(&dir, Permissions::from_mode(0o755))?;
        fs::write(dir.join("keep"), b"kept")?;

        ensure_private_dir(&dir)?;

        assert_eq!(mode_of(&dir)?, 0o700);
        assert_eq!(fs::read(dir.join("keep"))?, b"kept");
        Ok(())
    }

    #[test]
    fn ensure_private_dir_rejects_an_existing_regular_file() -> TestResult {
        let root = tempfile::tempdir()?;
        let file = root.path().join("file");
        fs::write(&file, b"not a directory")?;

        let err = ensure_private_dir(&file).expect_err("a regular file is not a directory");

        assert_eq!(err.action, "create directory");
        Ok(())
    }

    #[test]
    fn ensure_private_dir_refuses_a_directory_owned_by_another_user() -> TestResult {
        let root = tempfile::tempdir()?;
        let dir = root.path().join("child");
        fs::create_dir(&dir)?;
        fs::set_permissions(&dir, Permissions::from_mode(0o755))?;

        let err = ensure_private_dir_as(&dir, other_uid(), Path::new("/"))
            .expect_err("another user owns the directory");

        assert_eq!(err.kind(), ErrorKind::PermissionDenied);
        assert_eq!(err.action, "use directory");
        assert_eq!(mode_of(&dir)?, 0o755);
        Ok(())
    }

    #[test]
    fn ensure_private_dir_follows_a_safe_link_and_tightens_the_target() -> TestResult {
        let root = tempfile::tempdir()?;
        let trusted = fs::canonicalize(root.path())?;
        let me = rustix::process::geteuid();
        let target = trusted.join("target");
        let home = trusted.join("home");
        fs::create_dir(&target)?;
        fs::create_dir(&home)?;
        let link = home.join("link");
        std::os::unix::fs::symlink(&target, &link)?;
        fs::set_permissions(&target, Permissions::from_mode(0o755))?;
        fs::set_permissions(&home, Permissions::from_mode(0o700))?;

        ensure_private_dir_as(&link, me, &trusted)?;

        assert_eq!(mode_of(&target)?, 0o700);
        assert!(fs::symlink_metadata(&link)?.file_type().is_symlink());
        Ok(())
    }

    #[test]
    fn require_private_dir_creates_a_missing_directory_0700() -> TestResult {
        let root = tempfile::tempdir()?;
        let path = root.path().join("a").join("b");

        require_private_dir(&path)?;

        assert_eq!(mode_of(&path)?, 0o700);
        Ok(())
    }

    #[test]
    fn require_private_dir_accepts_an_existing_0700_directory() -> TestResult {
        let root = tempfile::tempdir()?;
        let dir = root.path().join("private");
        fs::create_dir(&dir)?;
        fs::set_permissions(&dir, Permissions::from_mode(0o700))?;

        require_private_dir(&dir)?;

        assert_eq!(mode_of(&dir)?, 0o700);
        Ok(())
    }

    #[test]
    fn require_private_dir_refuses_a_0755_directory_unchanged() -> TestResult {
        let root = tempfile::tempdir()?;
        let dir = root.path().join("open");
        fs::create_dir(&dir)?;
        fs::set_permissions(&dir, Permissions::from_mode(0o755))?;

        let err = require_private_dir(&dir).expect_err("a 0755 directory is not private");

        assert!(
            matches!(&err, PrivateDirError::NotPrivate { path, mode }
                if path == &dir && *mode == Mode::from_bits_retain(0o755)),
            "{err}"
        );
        assert_eq!(mode_of(&dir)?, 0o755);
        Ok(())
    }

    #[test]
    fn require_private_dir_refuses_a_foreign_owner() -> TestResult {
        let root = tempfile::tempdir()?;
        let dir = root.path().join("private");
        fs::create_dir(&dir)?;
        fs::set_permissions(&dir, Permissions::from_mode(0o700))?;

        let err = require_private_dir_as(&dir, other_uid(), Path::new("/"))
            .expect_err("another user owns it");

        assert!(
            matches!(&err, PrivateDirError::Io(io_err) if io_err.action == "use directory"),
            "{err}"
        );
        Ok(())
    }

    #[test]
    fn require_private_dir_accepts_a_link_in_a_private_home_to_a_private_directory() -> TestResult {
        let root = tempfile::tempdir()?;
        let trusted = fs::canonicalize(root.path())?;
        let me = rustix::process::geteuid();
        let target = trusted.join("target");
        let home = trusted.join("home");
        fs::create_dir(&target)?;
        fs::create_dir(&home)?;
        let link = home.join("link");
        std::os::unix::fs::symlink(&target, &link)?;
        fs::set_permissions(&target, Permissions::from_mode(0o700))?;
        fs::set_permissions(&home, Permissions::from_mode(0o700))?;

        require_private_dir_as(&link, me, &trusted)?;
        Ok(())
    }

    #[test]
    fn require_private_dir_refuses_a_link_into_a_group_writable_directory() -> TestResult {
        let root = tempfile::tempdir()?;
        let trusted = fs::canonicalize(root.path())?;
        let me = rustix::process::geteuid();
        let shared = trusted.join("shared");
        let target = shared.join("target");
        fs::create_dir(&shared)?;
        fs::create_dir(&target)?;
        let link = trusted.join("link");
        std::os::unix::fs::symlink(&target, &link)?;
        fs::set_permissions(&target, Permissions::from_mode(0o700))?;
        fs::set_permissions(&shared, Permissions::from_mode(0o775))?;

        let err = require_private_dir_as(&link, me, &trusted)
            .expect_err("a group-writable ancestor is unsafe");
        match err {
            PrivateDirError::Io(e) => {
                assert_eq!(e.action, "use directory");
                assert_eq!(e.kind(), ErrorKind::PermissionDenied);
                assert_eq!(e.path, trusted.join("shared"));
            }
            other @ PrivateDirError::NotPrivate { .. } => panic!("expected io error, got {other}"),
        }
        Ok(())
    }

    #[test]
    fn require_private_dir_accepts_a_link_into_a_sticky_directory_entry_it_owns() -> TestResult {
        let root = tempfile::tempdir()?;
        let trusted = fs::canonicalize(root.path())?;
        let me = rustix::process::geteuid();
        let sticky = trusted.join("sticky");
        let target = sticky.join("target");
        fs::create_dir(&sticky)?;
        fs::create_dir(&target)?;
        let link = trusted.join("link");
        std::os::unix::fs::symlink(&target, &link)?;
        fs::set_permissions(&target, Permissions::from_mode(0o700))?;
        fs::set_permissions(&sticky, Permissions::from_mode(0o1777))?;

        require_private_dir_as(&link, me, &trusted)?;
        Ok(())
    }

    #[test]
    fn directory_walk_refuses_a_link_whose_ancestor_another_user_owns() -> TestResult {
        let root = tempfile::tempdir()?;
        let trusted = fs::canonicalize(root.path())?;
        let target = trusted.join("target");
        fs::create_dir(&target)?;
        let link = trusted.join("link");
        std::os::unix::fs::symlink(&target, &link)?;
        fs::set_permissions(&target, Permissions::from_mode(0o700))?;

        assert_foreign_directory_refused(&link, &trusted)?;
        Ok(())
    }

    #[test]
    fn a_plain_path_under_a_group_writable_parent_is_refused() -> TestResult {
        let root = tempfile::tempdir()?;
        let trusted = fs::canonicalize(root.path())?;
        let open = trusted.join("open");
        fs::create_dir(&open)?;
        fs::set_permissions(&open, Permissions::from_mode(0o777))?;

        let err =
            require_private_dir_as(&open.join("private"), rustix::process::geteuid(), &trusted)
                .expect_err("writable parent must be refused");
        match err {
            PrivateDirError::Io(error) => {
                assert_eq!(error.kind(), ErrorKind::PermissionDenied);
                assert_eq!(error.path, open);
            }
            other @ PrivateDirError::NotPrivate { .. } => panic!("expected io error, got {other}"),
        }
        Ok(())
    }

    /// The attack: someone who can write to a shared directory plants a link there pointing at a
    /// directory of the user's. Every directory on the target's own path is the user's, so only
    /// the directory holding the link shows the danger.
    #[test]
    fn a_link_planted_in_a_world_writable_directory_is_refused() -> TestResult {
        let root = tempfile::tempdir()?;
        let target = root.path().join("home").join("dir");
        fs::create_dir_all(&target)?;
        let shared = root.path().join("shared");
        fs::create_dir(&shared)?;
        fs::set_permissions(&shared, Permissions::from_mode(0o777))?;
        let link = shared.join("evil");
        std::os::unix::fs::symlink(&target, &link)?;

        for result in [
            ensure_private_dir(&link),
            require_private_dir(&link).map_err(|error| match error {
                PrivateDirError::Io(error) => error,
                other @ PrivateDirError::NotPrivate { .. } => {
                    PathIo::new("use directory", &link, io::Error::other(other.to_string()))
                }
            }),
        ] {
            let error = result.expect_err(
                "a link planted in a world-writable directory must be refused, not followed",
            );
            assert_eq!(error.path, fs::canonicalize(&shared)?);
            assert_eq!(error.kind(), ErrorKind::PermissionDenied);
        }
        Ok(())
    }

    /// Nothing is created through a refused link.
    #[test]
    fn nothing_is_created_through_a_refused_link() -> TestResult {
        let root = tempfile::tempdir()?;
        let trusted = fs::canonicalize(root.path())?;
        let me = rustix::process::geteuid();
        let elsewhere = trusted.join("elsewhere");
        fs::create_dir(&elsewhere)?;
        let shared = trusted.join("shared");
        fs::create_dir(&shared)?;
        fs::set_permissions(&shared, Permissions::from_mode(0o777))?;
        std::os::unix::fs::symlink(&elsewhere, shared.join("evil"))?;

        let result =
            ensure_private_dir_as(&shared.join("evil").join("new").join("dir"), me, &trusted);

        assert!(
            !elsewhere.join("new").exists(),
            "no directory may be created through a link in a world-writable directory"
        );
        assert!(result.is_err());
        Ok(())
    }

    /// Parent components are resolved on the open directory, even without links.
    #[test]
    fn a_non_canonical_path_without_links_is_accepted() -> TestResult {
        let root = tempfile::tempdir()?;
        let open = root.path().join("open");
        fs::create_dir_all(open.join("x"))?;
        fs::set_permissions(&open, Permissions::from_mode(0o755))?;

        require_private_dir(&open.join("x").join("..").join("private"))?;
        assert_eq!(mode_of(&open.join("private"))?, 0o700);
        Ok(())
    }

    /// A link in a root-owned directory to a directory the user owns, the shape of macOS's `/tmp`
    /// and `/var`, is followed when every directory around it is trusted.
    #[test]
    fn a_link_from_a_private_directory_through_a_sticky_one_is_followed() -> TestResult {
        let root = tempfile::tempdir()?;
        let sticky = root.path().join("private").join("tmp");
        fs::create_dir_all(&sticky)?;
        fs::set_permissions(&sticky, Permissions::from_mode(0o1777))?;
        std::os::unix::fs::symlink("private/tmp", root.path().join("tmp"))?;

        ensure_private_dir(&root.path().join("tmp").join("gang").join("state"))?;

        assert_eq!(mode_of(&sticky.join("gang").join("state"))?, 0o700);
        Ok(())
    }

    fn other_uid() -> Uid {
        Uid::from_raw(rustix::process::geteuid().as_raw().wrapping_add(1))
    }

    fn assert_foreign_directory_refused(path: &Path, foreign: &Path) -> TestResult {
        let fixture_uid = fs::metadata(foreign)?.uid();
        let owner = Uid::from_raw(fixture_uid.wrapping_add(1));
        let root_owner = fixture_uid.wrapping_add(2);
        let root = Path::new("/");
        let root_step = open_step(None, root, root)?;
        let error = walk_owned_dir(path, owner, foreign, true, &root_step, root_owner)
            .map(|_| ())
            .expect_err("foreign directory must be refused");
        assert_eq!(error.kind(), ErrorKind::PermissionDenied);
        assert_eq!(error.path, foreign);
        Ok(())
    }

    #[test]
    fn foreign_intermediate_is_refused_before_creation() -> TestResult {
        let root = tempfile::tempdir()?;
        let sticky = fs::canonicalize(root.path())?.join("sticky");
        fs::create_dir(&sticky)?;
        fs::set_permissions(&sticky, Permissions::from_mode(0o1777))?;
        let foreign = sticky.join("foreign");
        fs::create_dir(&foreign)?;
        let child = foreign.join("new");
        assert_foreign_directory_refused(&child, &foreign)?;
        assert!(!child.exists(), "foreign intermediate permitted creation");
        Ok(())
    }

    #[test]
    fn parent_component_does_not_erase_foreign_traversal() -> TestResult {
        let root = tempfile::tempdir()?;
        let sticky = fs::canonicalize(root.path())?.join("sticky");
        fs::create_dir(&sticky)?;
        fs::set_permissions(&sticky, Permissions::from_mode(0o1777))?;
        let foreign = sticky.join("foreign");
        fs::create_dir(&foreign)?;
        let mine = sticky.join("mine");
        fs::create_dir(&mine)?;
        fs::create_dir(mine.join("target"))?;
        std::os::unix::fs::symlink("target", mine.join("link"))?;
        let path = foreign.join("..").join("mine").join("link");
        assert_foreign_directory_refused(&path, &foreign)
    }

    #[test]
    fn private_dir_write_survives_parent_replacement() -> TestResult {
        let root = tempfile::tempdir()?;
        let parent = root.path().join("parent");
        let directory = parent.join("private");
        let cap = ensure_private_dir(&directory)?;
        let moved = root.path().join("moved");
        fs::rename(&parent, &moved)?;
        fs::create_dir_all(&directory)?;
        cap.write_atomic("token", b"secret", PRIVATE_FILE)?;
        assert_eq!(fs::read(moved.join("private/token"))?, b"secret");
        assert!(!directory.join("token").exists());
        Ok(())
    }

    #[test]
    fn private_dir_write_refuses_separator() -> TestResult {
        let root = tempfile::tempdir()?;
        let cap = ensure_private_dir(&root.path().join("private"))?;
        let error = cap
            .write_atomic("nested/token", b"secret", PRIVATE_FILE)
            .expect_err("a name containing a separator is invalid");
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
        assert_eq!(error.path, root.path().join("private/nested/token"));
        Ok(())
    }

    #[test]
    fn checked_write_failure_preserves_destination_and_removes_temporary() -> TestResult {
        #[derive(Debug)]
        enum CheckError {
            Io(PathIo),
            Rejected,
        }
        impl From<PathIo> for CheckError {
            fn from(error: PathIo) -> Self {
                Self::Io(error)
            }
        }

        let root = tempfile::tempdir()?;
        let directory = root.path().join("private");
        let cap = ensure_private_dir(&directory)?;
        cap.write_atomic("state", b"old", PRIVATE_FILE)?;
        let result = cap.write_atomic_checked("state", b"new", PRIVATE_FILE, || {
            assert_eq!(
                fs::read(directory.join("state")).expect("read destination"),
                b"old"
            );
            assert_eq!(fs::read_dir(&directory).expect("read directory").count(), 2);
            Err(CheckError::Rejected)
        });
        match result {
            Err(CheckError::Rejected) => {}
            Err(CheckError::Io(error)) => panic!("unexpected filesystem error: {error}"),
            Ok(()) => panic!("the check must reject publication"),
        }
        assert_eq!(fs::read(directory.join("state"))?, b"old");
        assert_eq!(fs::read_dir(&directory)?.count(), 1);
        Ok(())
    }

    #[test]
    fn private_dir_try_lock_contends_and_releases_on_same_path() -> TestResult {
        let _guard = gang_testkit::fork_gate::lock_user();
        let root = tempfile::tempdir()?;
        let directory = root.path().join("private");
        let cap = ensure_private_dir(&directory)?;
        let lock = cap
            .try_lock("mutation.lock")?
            .ok_or("first lock was busy")?;
        assert_eq!(mode_of(&directory.join("mutation.lock"))?, 0o600);
        assert!(cap.try_lock("mutation.lock")?.is_none());
        drop(lock);
        assert!(cap.try_lock("mutation.lock")?.is_some());
        assert!(directory.join("mutation.lock").exists());
        Ok(())
    }

    #[test]
    fn private_dir_try_lock_refuses_links_and_non_regular_files() -> TestResult {
        let root = tempfile::tempdir()?;
        let directory = root.path().join("private");
        let cap = ensure_private_dir(&directory)?;
        fs::write(directory.join("target"), b"data")?;
        std::os::unix::fs::symlink("target", directory.join("link"))?;
        assert!(cap.try_lock("link").is_err());
        fs::create_dir(directory.join("subdir"))?;
        assert!(cap.try_lock("subdir").is_err());
        Ok(())
    }

    #[test]
    fn existing_parents_are_left_unchanged() -> TestResult {
        let root = tempfile::tempdir()?;
        let parent = root.path().join("parent");
        fs::create_dir(&parent)?;
        fs::set_permissions(&parent, Permissions::from_mode(0o755))?;

        ensure_private_dir(&parent.join("child"))?;

        assert_eq!(mode_of(&parent)?, 0o755);
        assert_eq!(mode_of(&parent.join("child"))?, 0o700);
        Ok(())
    }

    #[test]
    fn write_atomic_creates_a_file_with_mode_0600() -> TestResult {
        let root = tempfile::tempdir()?;
        let path = root.path().join("token");

        write_atomic(&path, b"secret", PRIVATE_FILE)?;

        assert_eq!(mode_of(&path)?, 0o600);
        assert_eq!(fs::read(&path)?, b"secret");
        Ok(())
    }

    #[test]
    fn write_atomic_replaces_existing_content() -> TestResult {
        let root = tempfile::tempdir()?;
        let path = root.path().join("state");
        write_atomic(&path, b"old and longer", PRIVATE_FILE)?;

        write_atomic(&path, b"new", PRIVATE_FILE)?;

        assert_eq!(fs::read(&path)?, b"new");
        Ok(())
    }

    #[test]
    fn write_atomic_replaces_a_0644_file_with_a_0600_one() -> TestResult {
        let root = tempfile::tempdir()?;
        let path = root.path().join("state");
        write_atomic(&path, b"old", PUBLIC_FILE)?;

        write_atomic(&path, b"new", PRIVATE_FILE)?;

        assert_eq!(mode_of(&path)?, 0o600);
        assert_eq!(fs::read(&path)?, b"new");
        Ok(())
    }

    #[test]
    fn write_atomic_leaves_exactly_one_directory_entry() -> TestResult {
        let root = tempfile::tempdir()?;
        let path = root.path().join("state");

        write_atomic(&path, b"one", PRIVATE_FILE)?;
        write_atomic(&path, b"two", PRIVATE_FILE)?;

        assert_eq!(fs::read_dir(root.path())?.count(), 1);
        Ok(())
    }

    #[test]
    fn write_atomic_fails_without_a_temporary_file_when_the_parent_is_missing() -> TestResult {
        let root = tempfile::tempdir()?;
        let path = root.path().join("missing").join("state");

        let err = write_atomic(&path, b"data", PRIVATE_FILE).expect_err("parent does not exist");

        assert!(err.is_not_found());
        assert_eq!(err.action, "create temporary file for");
        assert_eq!(err.path, path);
        Ok(())
    }

    #[test]
    fn write_atomic_failing_at_the_rename_reports_replace_and_leaves_no_temporary() -> TestResult {
        let root = tempfile::tempdir()?;
        let target = root.path().join("target");
        fs::create_dir(&target)?;
        fs::write(target.join("inside"), b"occupied")?;

        let err = write_atomic(&target, b"x", PRIVATE_FILE)
            .expect_err("a non-empty directory cannot be replaced by a file");

        assert_eq!(err.action, "replace");
        assert_eq!(err.path, target);
        let mut names = fs::read_dir(root.path())?
            .map(|entry| entry.map(|entry| entry.file_name().to_string_lossy().into_owned()))
            .collect::<io::Result<Vec<String>>>()?;
        names.sort();
        assert_eq!(names, ["target"]);
        Ok(())
    }

    #[test]
    fn write_new_atomic_creates_a_file_with_mode_0600_and_returns_true() -> TestResult {
        let root = tempfile::tempdir()?;
        let path = root.path().join("token");

        assert!(write_new_atomic(&path, b"secret", PRIVATE_FILE)?);

        assert_eq!(mode_of(&path)?, 0o600);
        assert_eq!(fs::read(&path)?, b"secret");
        Ok(())
    }

    #[test]
    fn write_new_atomic_creates_a_file_with_mode_0644() -> TestResult {
        let root = tempfile::tempdir()?;
        let path = root.path().join("public");

        assert!(write_new_atomic(&path, b"open", PUBLIC_FILE)?);

        assert_eq!(mode_of(&path)?, 0o644);
        assert_eq!(fs::read(&path)?, b"open");
        Ok(())
    }

    #[test]
    fn write_new_atomic_keeps_the_first_file_and_returns_false_for_the_second() -> TestResult {
        let root = tempfile::tempdir()?;
        let path = root.path().join("state");
        assert!(write_new_atomic(&path, b"first", PRIVATE_FILE)?);

        assert!(!write_new_atomic(&path, b"second", PRIVATE_FILE)?);

        assert_eq!(fs::read(&path)?, b"first");
        assert_eq!(fs::read_dir(root.path())?.count(), 1);
        Ok(())
    }

    #[test]
    fn write_new_atomic_leaves_no_temporary_file_when_the_path_exists() -> TestResult {
        let root = tempfile::tempdir()?;
        let path = root.path().join("state");
        fs::write(&path, b"existing")?;

        assert!(!write_new_atomic(&path, b"new", PRIVATE_FILE)?);

        assert_eq!(fs::read(&path)?, b"existing");
        assert_eq!(fs::read_dir(root.path())?.count(), 1);
        Ok(())
    }

    #[test]
    fn write_new_atomic_fails_without_a_temporary_file_when_the_parent_is_missing() -> TestResult {
        let root = tempfile::tempdir()?;
        let path = root.path().join("missing").join("state");

        let err =
            write_new_atomic(&path, b"data", PRIVATE_FILE).expect_err("parent does not exist");

        assert!(err.is_not_found());
        assert_eq!(err.action, "create temporary file for");
        assert_eq!(err.path, path);
        assert_eq!(fs::read_dir(root.path())?.count(), 0);
        Ok(())
    }

    #[test]
    fn read_optional_is_none_for_a_missing_file_and_some_for_a_present_one() -> TestResult {
        let root = tempfile::tempdir()?;
        let path = root.path().join("file");
        assert_eq!(read_optional(&path)?, None);

        fs::write(&path, b"data")?;

        assert_eq!(read_optional(&path)?.as_deref(), Some(&b"data"[..]));
        Ok(())
    }

    #[test]
    fn read_to_string_optional_reads_text_and_reports_invalid_utf8() -> TestResult {
        let root = tempfile::tempdir()?;
        let path = root.path().join("text");
        assert_eq!(read_to_string_optional(&path)?, None);

        fs::write(&path, "héllo")?;
        assert_eq!(read_to_string_optional(&path)?.as_deref(), Some("héllo"));

        fs::write(&path, b"\xff\xfe")?;
        let err = read_to_string_optional(&path).expect_err("contents are not UTF-8");
        assert_eq!(err.kind(), ErrorKind::InvalidData);
        Ok(())
    }

    #[test]
    fn remove_optional_ignores_a_missing_file_and_removes_an_existing_one() -> TestResult {
        let root = tempfile::tempdir()?;
        let path = root.path().join("file");
        remove_optional(&path)?;

        fs::write(&path, b"data")?;
        remove_optional(&path)?;

        assert!(!path.exists());
        Ok(())
    }

    #[test]
    fn remove_optional_fails_for_a_directory_and_is_not_not_found() -> TestResult {
        let root = tempfile::tempdir()?;
        let dir = root.path().join("dir");
        DirBuilder::new().mode(0o700).create(&dir)?;

        let err = remove_optional(&dir).expect_err("a directory is not a file");

        assert!(!err.is_not_found());
        assert_eq!(err.action, "remove");
        Ok(())
    }

    #[test]
    fn space_reports_the_filesystem_of_a_directory() -> TestResult {
        let root = tempfile::tempdir()?;

        let size = space(root.path())?;

        assert!(size.total.get() > 0);
        assert!(size.available <= size.total);
        Ok(())
    }

    #[test]
    fn space_of_a_missing_path_is_not_found_from_statvfs() -> TestResult {
        let root = tempfile::tempdir()?;

        let err = space(&root.path().join("missing")).expect_err("path does not exist");

        assert!(err.is_not_found());
        assert_eq!(err.action, "statvfs");
        Ok(())
    }

    #[test]
    fn usage_of_an_empty_directory_is_zero() -> TestResult {
        let root = tempfile::tempdir()?;

        assert_eq!(usage(root.path())?, Bytes::new(0));
        Ok(())
    }

    #[test]
    fn usage_of_a_missing_directory_is_zero() -> TestResult {
        let root = tempfile::tempdir()?;

        assert_eq!(usage(&root.path().join("missing"))?, Bytes::new(0));
        Ok(())
    }

    #[test]
    fn usage_counts_the_allocated_bytes_of_nested_files() -> TestResult {
        let root = tempfile::tempdir()?;
        let nested = root.path().join("a").join("b");
        fs::create_dir_all(&nested)?;
        let top = root.path().join("top");
        let deep = nested.join("deep");
        fs::write(&top, vec![1_u8; 5_000])?;
        fs::write(&deep, vec![2_u8; 70_000])?;

        let total = usage(root.path())?.get();
        let allocated = [&top, &deep]
            .into_iter()
            .map(|file| fs::symlink_metadata(file).map(|m| m.blocks().saturating_mul(512)))
            .sum::<io::Result<u64>>()?;

        assert!(total >= 75_000);
        assert_eq!(total, allocated);
        Ok(())
    }

    #[test]
    fn usage_counts_hard_links_in_different_directories_once() -> TestResult {
        let root = tempfile::tempdir()?;
        let first = root.path().join("first");
        let second = root.path().join("second");
        fs::create_dir(&first)?;
        fs::create_dir(&second)?;
        let file = first.join("file");
        fs::write(&file, vec![1_u8; 16_384])?;
        let single_link_usage = usage(root.path())?;
        assert!(single_link_usage.get() > 0);

        fs::hard_link(&file, second.join("link"))?;

        assert_eq!(usage(root.path())?, single_link_usage);
        Ok(())
    }

    #[test]
    fn usage_does_not_count_a_symlink_to_a_file_outside() -> TestResult {
        let root = tempfile::tempdir()?;
        let outside = tempfile::tempdir()?;
        let target = outside.path().join("large");
        fs::write(&target, vec![3_u8; 4 * 1024 * 1024])?;
        std::os::unix::fs::symlink(&target, root.path().join("link"))?;

        assert_eq!(usage(root.path())?, Bytes::new(0));
        Ok(())
    }

    #[test]
    fn remove_dir_optional_accepts_a_missing_directory() -> TestResult {
        let root = tempfile::tempdir()?;
        remove_dir_optional(&root.path().join("missing"))?;
        Ok(())
    }

    /// Restores owner access to its directories, outermost first, when dropped, so a failed test
    /// leaves a tree its temporary directory can delete.
    struct OwnerAccess(Vec<PathBuf>);

    impl Drop for OwnerAccess {
        fn drop(&mut self) {
            for directory in &self.0 {
                // A directory that was removed has nothing to restore.
                let _ = fs::set_permissions(directory, Permissions::from_mode(0o700));
            }
        }
    }

    /// Owned directories that are read-only or search-only are removed with their contents, and a
    /// link to an external read-only directory is removed without being followed.
    #[test]
    fn remove_dir_optional_removes_owned_read_only_trees_without_following_links() -> TestResult {
        let root = tempfile::tempdir()?;
        let outside = tempfile::tempdir()?;
        let external = outside.path().join("external");
        let tree = root.path().join("tree");
        let read_only = tree.join("read-only");
        let search_only = read_only.join("search-only");
        let _access = OwnerAccess(vec![
            external.clone(),
            tree.clone(),
            read_only.clone(),
            search_only.clone(),
        ]);
        fs::create_dir(&external)?;
        fs::write(external.join("data"), b"external data")?;
        fs::set_permissions(&external, Permissions::from_mode(0o555))?;
        fs::create_dir_all(&search_only)?;
        fs::write(read_only.join("file"), b"stale")?;
        fs::write(search_only.join("file"), b"stale")?;
        std::os::unix::fs::symlink(&external, read_only.join("external"))?;
        fs::set_permissions(&search_only, Permissions::from_mode(0o100))?;
        fs::set_permissions(&read_only, Permissions::from_mode(0o555))?;
        fs::set_permissions(&tree, Permissions::from_mode(0o555))?;

        remove_dir_optional(&tree)?;

        assert_eq!(
            fs::symlink_metadata(&tree)
                .map_err(|error| error.kind())
                .err(),
            Some(ErrorKind::NotFound)
        );
        assert_eq!(mode_of(&external)?, 0o555);
        assert_eq!(fs::read(external.join("data"))?, b"external data");
        assert_eq!(fs::read_dir(&external)?.count(), 1);
        Ok(())
    }

    /// An owned directory without owner read or search access is removed on Linux, which pins it
    /// without opening it for reading. Apple has no such pin, so removal fails closed, naming the
    /// directory and leaving it and its contents untouched.
    #[test]
    fn remove_dir_optional_removes_sealed_directories_where_pinnable() -> TestResult {
        for mode in [0o000, 0o200] {
            let root = tempfile::tempdir()?;
            let tree = root.path().join("tree");
            let sealed = tree.join("sealed");
            let _access = OwnerAccess(vec![tree.clone(), sealed.clone()]);
            fs::create_dir_all(&sealed)?;
            fs::write(sealed.join("file"), b"stale")?;
            fs::set_permissions(&sealed, Permissions::from_mode(mode))?;
            fs::set_permissions(&tree, Permissions::from_mode(0o555))?;

            let removed = remove_dir_optional(&tree);

            if cfg!(target_os = "linux") {
                removed?;
                assert_eq!(
                    fs::symlink_metadata(&tree)
                        .map_err(|error| error.kind())
                        .err(),
                    Some(ErrorKind::NotFound)
                );
            } else {
                let error = removed.expect_err("a sealed directory cannot be pinned on Apple");
                assert_eq!(error.path, sealed);
                assert_eq!(error.source.kind(), ErrorKind::PermissionDenied);
                assert_eq!(
                    fs::symlink_metadata(&sealed)?.permissions().mode() & 0o777,
                    mode
                );
                fs::set_permissions(&sealed, Permissions::from_mode(0o700))?;
                assert_eq!(fs::read(sealed.join("file"))?, b"stale");
            }
        }
        Ok(())
    }

    #[test]
    fn private_fifo_has_private_mode_and_round_trips_bytes() -> TestResult {
        use std::io::{Read, Write};
        use std::os::unix::fs::{FileTypeExt, OpenOptionsExt};

        let root = tempfile::tempdir()?;
        let path = root.path().join("fifo");
        create_private_fifo(&path)?;
        let metadata = fs::metadata(&path)?;
        assert!(metadata.file_type().is_fifo());
        let mode = metadata.permissions().mode() & 0o777;
        assert_eq!(mode & 0o077, 0);
        let baseline = root.path().join("mode-baseline");
        fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&baseline)?;
        assert_eq!(mode & 0o600, fs::metadata(baseline)?.mode() & 0o600);
        assert_eq!(mode & !0o600, 0);

        // An unusually restrictive umask may have removed the owner's access.
        fs::set_permissions(&path, Permissions::from_mode(0o600))?;
        let reader_path = path.clone();
        let reader = std::thread::spawn(move || -> io::Result<[u8; 5]> {
            let mut fifo = File::open(reader_path)?;
            let mut bytes = [0; 5];
            fifo.read_exact(&mut bytes)?;
            Ok(bytes)
        });
        let mut writer = fs::OpenOptions::new().write(true).open(&path)?;
        writer.write_all(b"hello")?;
        let bytes = reader.join().expect("FIFO reader thread must not panic")?;
        assert_eq!(&bytes, b"hello");
        Ok(())
    }

    #[test]
    fn replace_symlink_replaces_an_existing_link() -> TestResult {
        let root = tempfile::tempdir()?;
        let link = root.path().join("entry");
        std::os::unix::fs::symlink("old", &link)?;

        replace_symlink(Path::new("new"), &link)?;

        assert_eq!(fs::read_link(&link)?, Path::new("new"));
        Ok(())
    }

    #[test]
    fn private_fifo_rejects_existing_path_and_names_it() -> TestResult {
        let root = tempfile::tempdir()?;
        let path = root.path().join("existing");
        fs::write(&path, b"existing")?;

        let error = create_private_fifo(&path).expect_err("existing path cannot be created");
        assert_eq!(error.action, "create fifo");
        assert_eq!(error.path, path);
        assert!(error.to_string().contains(&path.display().to_string()));
        Ok(())
    }

    #[test]
    fn replace_symlink_preserves_a_sibling_with_the_tmp_extension() -> TestResult {
        let root = tempfile::tempdir()?;
        let link = root.path().join("entry.exe");
        let sibling = root.path().join("entry.tmp");
        fs::write(&sibling, b"keep")?;

        replace_symlink(Path::new("target"), &link)?;

        assert_eq!(fs::read_link(&link)?, Path::new("target"));
        assert_eq!(fs::read(&sibling)?, b"keep");
        Ok(())
    }

    #[test]
    fn replace_symlink_does_not_remove_an_existing_staging_file() -> TestResult {
        let root = tempfile::tempdir()?;
        let link = root.path().join("entry");
        let staging = root
            .path()
            .join(format!(".entry.gang-link-{}", std::process::id()));
        fs::write(&staging, b"keep")?;

        assert!(replace_symlink(Path::new("target"), &link).is_err());
        assert_eq!(fs::read(&staging)?, b"keep");
        Ok(())
    }

    #[test]
    fn private_fifo_rejects_nul_in_path() {
        use std::ffi::OsStr;

        let path = Path::new(OsStr::from_bytes(b"fifo\0name"));
        let error = create_private_fifo(path).expect_err("NUL cannot occur in a filesystem path");
        assert_eq!(error.path, path);
        assert_eq!(error.source.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn private_dir_write_ephemeral_writes_truncates_and_refuses_symlinks() -> TestResult {
        let root = tempfile::tempdir()?;
        let dir = ensure_private_dir(&root.path().join("side"))?;
        dir.write_ephemeral("cpu_weight", b"1000\n", PRIVATE_FILE)?;
        assert_eq!(
            dir.read_optional("cpu_weight")?.as_deref(),
            Some(b"1000\n".as_slice())
        );
        let mode = fs::symlink_metadata(root.path().join("side/cpu_weight"))?
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600);

        dir.write_ephemeral("cpu_weight", b"20", PRIVATE_FILE)?;
        assert_eq!(
            dir.read_optional("cpu_weight")?.as_deref(),
            Some(b"20".as_slice())
        );

        assert!(
            dir.write_ephemeral("sub/file", b"bad", PRIVATE_FILE)
                .is_err()
        );

        let target = root.path().join("outside");
        fs::write(&target, b"keep")?;
        std::os::unix::fs::symlink(&target, root.path().join("side/link"))?;
        assert!(
            dir.write_ephemeral("link", b"overwrite", PRIVATE_FILE)
                .is_err()
        );
        assert_eq!(fs::read(&target)?, b"keep");
        Ok(())
    }
}
