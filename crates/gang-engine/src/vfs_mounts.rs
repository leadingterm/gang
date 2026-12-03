//! Mounts owned by one supervised attempt's private namespaces.

use std::ffi::CString;
use std::io;
use std::os::fd::{AsRawFd, OwnedFd};
use std::path::{Component, Path, PathBuf};

use rustix::fs::{self, FileType, Mode, OFlags};
use rustix::mount::{self, MountFlags};
use rustix::process::{getgid, getuid};

pub(crate) struct AttemptMounts {
    lower: PathBuf,
    upper: PathBuf,
    work: PathBuf,
    merged: PathBuf,
}

impl AttemptMounts {
    pub(crate) fn new(attempt: &Path) -> io::Result<Self> {
        let lower = attempt.join("vfs-lower");
        let upper = attempt.join("vfs-upper");
        let work = attempt.join("vfs-work");
        let merged = attempt.join("work");
        for path in [&lower, &upper, &work, &merged] {
            validate_path(path)?;
        }
        Ok(Self {
            lower,
            upper,
            work,
            merged,
        })
    }

    pub(crate) fn mount_lower(&self) -> io::Result<OwnedFd> {
        let fd = fs::open(
            "/dev/fuse",
            OFlags::RDWR | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        )?;
        let stat = fs::fstat(&fd)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::CharacterDevice
            || fs::major(stat.st_rdev) != 10
            || fs::minor(stat.st_rdev) != 229
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid FUSE device",
            ));
        }
        let options = cstring(format!(
            "fd={},rootmode=40000,user_id={},group_id={},default_permissions,max_read=131072",
            fd.as_raw_fd(),
            getuid().as_raw(),
            getgid().as_raw()
        ))?;
        mount::mount(
            "fuse",
            &self.lower,
            "fuse",
            MountFlags::RDONLY | MountFlags::NODEV | MountFlags::NOSUID,
            Some(options.as_c_str()),
        )?;
        Ok(fd)
    }

    pub(crate) fn mount_merged(&self) -> io::Result<OwnedFd> {
        let flags = OFlags::PATH | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW;
        let lower = fs::open(&self.lower, flags, Mode::empty())?;
        let upper = fs::open(&self.upper, flags, Mode::empty())?;
        let work = fs::open(&self.work, flags, Mode::empty())?;
        let options = cstring(format!(
            "lowerdir=/proc/self/fd/{},upperdir=/proc/self/fd/{},workdir=/proc/self/fd/{},userxattr,index=off,xino=off,metacopy=off,redirect_dir=nofollow",
            lower.as_raw_fd(),
            upper.as_raw_fd(),
            work.as_raw_fd()
        ))?;
        let result = mount::mount(
            "overlay",
            &self.merged,
            "overlay",
            MountFlags::NODEV | MountFlags::NOSUID,
            Some(options.as_c_str()),
        );
        drop((lower, upper, work));
        result?;
        fs::open(
            &self.merged,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        )
        .map_err(Into::into)
    }
}

fn validate_path(path: &Path) -> io::Result<()> {
    let Some(value) = path.to_str() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "mount path is not UTF-8",
        ));
    };
    if !path.is_absolute()
        || path.file_name().is_none()
        || path
            .components()
            .any(|component| matches!(component, Component::ParentDir | Component::CurDir))
        || value.contains([',', ':', '\n', '\0', '\\'])
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid mount path",
        ));
    }
    Ok(())
}

fn cstring(value: String) -> io::Result<CString> {
    CString::new(value).map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
}
