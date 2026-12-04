use std::fs::{File, Metadata};
use std::io::Read;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct LaunchGeneration {
    pub(crate) artifact: [u8; 32],
    pub(crate) config: [u8; 32],
}

#[derive(Default)]
pub(crate) struct FileDigest(Mutex<Option<(Fingerprint, [u8; 32])>>);

#[derive(PartialEq, Eq)]
struct Fingerprint {
    device: u64,
    inode: u64,
    size: u64,
    changed: (i64, i64),
}

impl Fingerprint {
    fn of(metadata: &Metadata) -> Self {
        Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            size: metadata.size(),
            changed: (metadata.ctime(), metadata.ctime_nsec()),
        }
    }
}

impl FileDigest {
    pub(crate) fn at(&self, path: &Path) -> Option<[u8; 32]> {
        self.read(File::open(path).ok()?)
    }

    fn read(&self, mut file: File) -> Option<[u8; 32]> {
        let metadata = file.metadata().ok()?;
        if !metadata.is_file() {
            return None;
        }
        let key = Fingerprint::of(&metadata);
        let mut cached = self.0.lock();
        if let Some((old, digest)) = &*cached
            && old == &key
        {
            return Some(*digest);
        }
        let mut hasher = Sha256::new();
        let mut buffer = [0; 8192];
        loop {
            let read = file.read(&mut buffer).ok()?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
        }
        if Fingerprint::of(&file.metadata().ok()?) != key {
            return None;
        }
        let digest = hasher.finalize().into();
        *cached = Some((key, digest));
        Some(digest)
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn legacy_worker(&self, pid: u32, lock: &Path) -> Option<[u8; 32]> {
        use std::io::{BufRead, BufReader};

        use rustix::fs::{self, AtFlags, Mode, OFlags};

        let flags = OFlags::RDONLY | OFlags::CLOEXEC;
        let process = fs::open(
            format!("/proc/{pid}"),
            flags | OFlags::DIRECTORY,
            Mode::empty(),
        )
        .ok()?;
        if fs::fstatfs(&process).ok()?.f_type != fs::PROC_SUPER_MAGIC {
            return None;
        }
        let open = |entry: &str| {
            fs::openat(&process, entry, flags, Mode::empty())
                .ok()
                .map(File::from)
        };
        let stdin = fs::statat(&process, "fd/0", AtFlags::empty()).ok()?;
        let lock = std::fs::metadata(lock).ok()?;
        if stdin.st_dev != lock.dev() || stdin.st_ino != lock.ino() {
            return None;
        }
        let mut info = String::new();
        open("fdinfo/0")?.read_to_string(&mut info).ok()?;
        if !info.lines().any(exclusive_flock) {
            return None;
        }
        if BufReader::new(open("cmdline")?).split(0).nth(1)?.ok()? != b"worker" {
            return None;
        }
        self.read(open("exe")?)
    }
}

#[cfg(target_os = "linux")]
fn exclusive_flock(line: &str) -> bool {
    let mut fields = line.split_ascii_whitespace();
    fields.next() == Some("lock:")
        && fields.nth(1) == Some("FLOCK")
        && fields.nth(1) == Some("WRITE")
}
