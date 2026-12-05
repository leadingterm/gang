//! Sealed metadata transfer for the VFS lower tree.

use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use gang_reapi::build::bazel::remote::execution::v2 as reapi;
use gang_types::Digest;
use prost::Message;
use rustix::fs::{self, MemfdFlags, OFlags, SealFlags};
use vfs_view::{Directory, Entry, EntryKind};

const MAGIC: [u8; 8] = *b"GVFS\x01\0\0\0";
const MAX_BYTES: usize = 128 * 1024 * 1024;
const MAX_PATH: usize = 4096;
const SEALS: SealFlags = SealFlags::WRITE
    .union(SealFlags::GROW)
    .union(SealFlags::SHRINK)
    .union(SealFlags::SEAL);

pub(crate) type LowerDirectory = Arc<Directory<Digest, Digest, Box<[u8]>>>;

pub(crate) struct Manifest {
    pub(crate) root: Digest,
    pub(crate) directories: HashMap<Digest, LowerDirectory>,
    pub(crate) work_dirs: Vec<PathBuf>,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn check_counts(directories: usize, work_dirs: usize, entries: usize) -> io::Result<()> {
    if directories.saturating_sub(1) > entries
        || work_dirs > MAX_BYTES / std::mem::size_of::<PathBuf>()
    {
        return Err(invalid("manifest count exceeds limit"));
    }
    Ok(())
}

fn path_text(path: &Path) -> io::Result<&str> {
    let path = path
        .to_str()
        .ok_or_else(|| invalid("work directory is not UTF-8"))?;
    if path.len() > MAX_PATH
        || path.as_bytes().contains(&0)
        || (!path.is_empty() && path.split('/').any(|part| matches!(part, "" | "." | "..")))
    {
        return Err(invalid("invalid work directory"));
    }
    Ok(path)
}

fn add_size(total: &mut usize, size: usize) -> io::Result<()> {
    *total = total
        .checked_add(size)
        .filter(|&n| n <= MAX_BYTES)
        .ok_or_else(|| invalid("manifest exceeds size limit"))?;
    Ok(())
}

fn write_digest(writer: &mut impl Write, digest: Digest) -> io::Result<()> {
    writer.write_all(digest.hash())?;
    writer.write_all(&digest.size().to_le_bytes())
}

fn write_u32(writer: &mut impl Write, value: usize) -> io::Result<()> {
    let value = u32::try_from(value).map_err(|_| invalid("manifest length overflow"))?;
    writer.write_all(&value.to_le_bytes())
}

pub(crate) fn encode(
    root: Digest,
    directories: &HashMap<Digest, reapi::Directory>,
    work_dirs: &[PathBuf],
    entries: usize,
) -> io::Result<OwnedFd> {
    check_counts(directories.len(), work_dirs.len(), entries)?;
    let mut total = MAGIC.len() + 40 + 8;
    for directory in directories.values() {
        add_size(&mut total, 44)?;
        add_size(&mut total, directory.encoded_len())?;
    }
    for path in work_dirs {
        add_size(&mut total, 4 + path_text(path)?.len())?;
    }
    let fd = fs::memfd_create(
        "gang-vfs-manifest",
        MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
    )?;
    let mut file = File::from(fd);
    {
        let mut writer = BufWriter::new(&mut file);
        writer.write_all(&MAGIC)?;
        write_digest(&mut writer, root)?;
        write_u32(&mut writer, directories.len())?;
        write_u32(&mut writer, work_dirs.len())?;
        for (digest, directory) in directories {
            write_digest(&mut writer, *digest)?;
            write_u32(&mut writer, directory.encoded_len())?;
            writer.write_all(&directory.encode_to_vec())?;
        }
        for path in work_dirs {
            let path = path_text(path)?;
            write_u32(&mut writer, path.len())?;
            writer.write_all(path.as_bytes())?;
        }
        writer.flush()?;
    }
    fs::fcntl_add_seals(&file, SEALS)?;
    let path = format!("/proc/self/fd/{}", file.as_raw_fd());
    let readonly = OpenOptions::new()
        .read(true)
        .custom_flags(OFlags::CLOEXEC.bits().cast_signed())
        .open(path)?;
    Ok(readonly.into())
}

fn read_exact(reader: &mut impl Read, bytes: &mut [u8]) -> io::Result<()> {
    reader.read_exact(bytes).map_err(|error| {
        if error.kind() == io::ErrorKind::UnexpectedEof {
            invalid("truncated manifest")
        } else {
            error
        }
    })
}

fn read_u32(reader: &mut impl Read) -> io::Result<usize> {
    let mut bytes = [0; 4];
    read_exact(reader, &mut bytes)?;
    Ok(u32::from_le_bytes(bytes) as usize)
}

fn read_digest(reader: &mut impl Read) -> io::Result<Digest> {
    let mut hash = [0; 32];
    let mut size = [0; 8];
    read_exact(reader, &mut hash)?;
    read_exact(reader, &mut size)?;
    Ok(Digest::new(hash, u64::from_le_bytes(size)))
}

fn child_digest(digest: Option<&reapi::Digest>) -> io::Result<Digest> {
    let digest = digest.ok_or_else(|| invalid("missing child digest"))?;
    gang_reapi::from_proto(digest).map_err(|_| invalid("invalid child digest"))
}

fn convert_directory(directory: reapi::Directory) -> io::Result<LowerDirectory> {
    let mut entries = Vec::with_capacity(
        directory.files.len() + directory.directories.len() + directory.symlinks.len(),
    );
    for file in directory.files {
        let digest = child_digest(file.digest.as_ref())?;
        entries.push(
            Entry::new(
                file.name.into_bytes().into_boxed_slice(),
                EntryKind::File {
                    content: digest,
                    length: digest.size(),
                    executable: file.is_executable,
                },
            )
            .map_err(|_| invalid("invalid entry name"))?,
        );
    }
    for child in directory.directories {
        let digest = child_digest(child.digest.as_ref())?;
        entries.push(
            Entry::new(
                child.name.into_bytes().into_boxed_slice(),
                EntryKind::Directory(digest),
            )
            .map_err(|_| invalid("invalid entry name"))?,
        );
    }
    for link in directory.symlinks {
        let target = link.target.into_bytes().into_boxed_slice();
        let length = u64::try_from(target.len()).map_err(|_| invalid("symlink length overflow"))?;
        entries.push(
            Entry::new(
                link.name.into_bytes().into_boxed_slice(),
                EntryKind::Symlink { target, length },
            )
            .map_err(|_| invalid("invalid entry name"))?,
        );
    }
    entries.sort_unstable_by(|a, b| a.name().cmp(b.name()));
    Ok(Arc::new(
        Directory::new(entries.into_boxed_slice()).map_err(|_| invalid("duplicate entry name"))?,
    ))
}

pub(crate) fn decode(fd: OwnedFd, entries: usize) -> io::Result<Manifest> {
    let flags = fs::fcntl_getfl(&fd)?;
    if flags.intersects(OFlags::ACCMODE | OFlags::PATH)
        || !fs::fcntl_get_seals(&fd)
            .map_err(|_| invalid("manifest is not sealable"))?
            .contains(SEALS)
    {
        return Err(invalid("manifest must be readonly and sealed"));
    }
    let mut file = File::from(fd);
    let length =
        usize::try_from(file.metadata()?.len()).map_err(|_| invalid("manifest size overflow"))?;
    if length > MAX_BYTES {
        return Err(invalid("manifest exceeds size limit"));
    }
    file.seek(SeekFrom::Start(0))?;
    let mut reader = BufReader::new(file);
    let mut magic = [0; 8];
    read_exact(&mut reader, &mut magic)?;
    if magic != MAGIC {
        return Err(invalid("invalid manifest magic"));
    }
    let root = read_digest(&mut reader)?;
    let count = read_u32(&mut reader)?;
    let work_count = read_u32(&mut reader)?;
    check_counts(count, work_count, entries)?;
    let mut budget = MAGIC.len() + 40 + 8;
    let mut directories = HashMap::with_capacity(count);
    let mut children = Vec::new();
    for _ in 0..count {
        let digest = read_digest(&mut reader)?;
        let size = read_u32(&mut reader)?;
        add_size(&mut budget, 44)?;
        add_size(&mut budget, size)?;
        if budget > length {
            return Err(invalid("truncated manifest"));
        }
        let mut bytes = vec![0; size];
        read_exact(&mut reader, &mut bytes)?;
        let directory = reapi::Directory::decode(bytes.as_slice())
            .map_err(|_| invalid("invalid directory protobuf"))?;
        for child in &directory.directories {
            children.push(child_digest(child.digest.as_ref())?);
        }
        if directories
            .insert(digest, convert_directory(directory)?)
            .is_some()
        {
            return Err(invalid("duplicate directory digest"));
        }
    }
    if !directories.contains_key(&root)
        || children
            .iter()
            .any(|child| !directories.contains_key(child))
    {
        return Err(invalid("missing directory digest"));
    }
    let mut work_dirs = Vec::with_capacity(work_count);
    for _ in 0..work_count {
        let size = read_u32(&mut reader)?;
        if size > MAX_PATH {
            return Err(invalid("work directory exceeds size limit"));
        }
        add_size(&mut budget, 4 + size)?;
        if budget > length {
            return Err(invalid("truncated manifest"));
        }
        let mut bytes = vec![0; size];
        read_exact(&mut reader, &mut bytes)?;
        let path = PathBuf::from(
            String::from_utf8(bytes).map_err(|_| invalid("work directory is not UTF-8"))?,
        );
        path_text(&path)?;
        work_dirs.push(path);
    }
    if budget != length {
        return Err(invalid("trailing manifest bytes"));
    }
    Ok(Manifest {
        root,
        directories,
        work_dirs,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const ENTRY_LIMIT: usize = 8;

    #[test]
    fn manifest_entry_limit_excludes_the_root_and_work_directories() -> io::Result<()> {
        let root = Digest::from_bytes(b"root");
        let child = Digest::from_bytes(b"child");
        let child_digest = gang_reapi::to_proto(&child).map_err(io::Error::other)?;
        let directory = reapi::Directory {
            directories: vec![reapi::DirectoryNode {
                name: "child".into(),
                digest: Some(child_digest),
            }],
            ..Default::default()
        };
        let directories = HashMap::from([(root, directory), (child, reapi::Directory::default())]);
        let work_dirs = [PathBuf::from("first"), PathBuf::from("second")];
        assert!(encode(root, &directories, &work_dirs, 0).is_err());
        assert!(decode(encode(root, &directories, &work_dirs, 1)?, 0).is_err());
        assert_eq!(
            decode(encode(root, &directories, &work_dirs, 1)?, 1)?.work_dirs,
            work_dirs
        );
        let root_only = HashMap::from([(root, reapi::Directory::default())]);
        assert_eq!(
            decode(encode(root, &root_only, &work_dirs, 0)?, 0)?.work_dirs,
            work_dirs
        );
        Ok(())
    }

    fn readonly(bytes: &[u8], seals: SealFlags) -> OwnedFd {
        let fd = fs::memfd_create(
            "manifest-test",
            MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
        )
        .unwrap();
        let mut file = File::from(fd);
        file.write_all(bytes).unwrap();
        fs::fcntl_add_seals(&file, seals).unwrap();
        OpenOptions::new()
            .read(true)
            .open(format!("/proc/self/fd/{}", file.as_raw_fd()))
            .unwrap()
            .into()
    }

    #[test]
    fn round_trip_preserves_tree_metadata_and_work_directories() {
        let root = Digest::from_bytes(b"root");
        let child = Digest::from_bytes(b"child");
        let content = Digest::from_bytes(b"contents");
        let tree = reapi::Directory {
            files: vec![reapi::FileNode {
                name: "run".into(),
                digest: Some(gang_reapi::to_proto(&content).unwrap()),
                is_executable: true,
                node_properties: None,
            }],
            directories: vec![reapi::DirectoryNode {
                name: "dir".into(),
                digest: Some(gang_reapi::to_proto(&child).unwrap()),
            }],
            symlinks: vec![reapi::SymlinkNode {
                name: "link".into(),
                target: "dir/target".into(),
                node_properties: None,
            }],
            node_properties: None,
        };
        let directories = HashMap::from([(root, tree), (child, reapi::Directory::default())]);
        let paths = vec![
            PathBuf::new(),
            PathBuf::from("cwd"),
            PathBuf::from("out/parent"),
        ];
        let fd = encode(root, &directories, &paths, ENTRY_LIMIT).unwrap();
        assert!(!fs::fcntl_getfl(&fd).unwrap().intersects(OFlags::ACCMODE));
        assert!(fs::fcntl_get_seals(&fd).unwrap().contains(SEALS));
        let manifest = decode(fd, ENTRY_LIMIT).unwrap();
        assert_eq!(manifest.root, root);
        assert_eq!(manifest.work_dirs, paths);
        let directory = &manifest.directories[&root];
        assert!(
            matches!(directory.lookup(b"run").unwrap().kind(), EntryKind::File { content: id, length, executable: true } if *id == content && *length == content.size())
        );
        assert!(
            matches!(directory.lookup(b"dir").unwrap().kind(), EntryKind::Directory(id) if *id == child)
        );
        assert!(
            matches!(directory.lookup(b"link").unwrap().kind(), EntryKind::Symlink { target, length: 10 } if target.as_ref() == b"dir/target")
        );
    }

    #[test]
    fn rejects_unsealed_writable_and_malformed_manifests() {
        assert_eq!(
            decode(readonly(b"bad", SealFlags::empty()), ENTRY_LIMIT)
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::InvalidData
        );
        let writable = fs::memfd_create(
            "manifest-test",
            MemfdFlags::CLOEXEC | MemfdFlags::ALLOW_SEALING,
        )
        .unwrap();
        fs::fcntl_add_seals(&writable, SEALS).unwrap();
        assert_eq!(
            decode(writable, ENTRY_LIMIT).err().unwrap().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            decode(readonly(b"bad", SEALS), ENTRY_LIMIT)
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::InvalidData
        );
        let root = Digest::from_bytes(b"root");
        let directories = HashMap::from([(root, reapi::Directory::default())]);
        for path in ["/absolute", ".", "a/../b", "a//b", "a/", "a\0b"] {
            assert!(
                encode(root, &directories, &[PathBuf::from(path)], ENTRY_LIMIT).is_err(),
                "accepted {path:?}"
            );
        }
        let missing = encode(root, &HashMap::new(), &[], ENTRY_LIMIT).unwrap();
        assert_eq!(
            decode(missing, ENTRY_LIMIT).err().unwrap().kind(),
            io::ErrorKind::InvalidData
        );
        let mut bytes = Vec::new();
        File::from(encode(root, &directories, &[], ENTRY_LIMIT).unwrap())
            .read_to_end(&mut bytes)
            .unwrap();
        bytes.push(0);
        assert_eq!(
            decode(readonly(&bytes, SEALS), ENTRY_LIMIT)
                .err()
                .unwrap()
                .kind(),
            io::ErrorKind::InvalidData
        );
    }
}
