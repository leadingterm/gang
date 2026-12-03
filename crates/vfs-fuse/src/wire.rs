use std::io::{self, IoSlice};
use std::mem::size_of;
use std::os::fd::AsFd;

use polyfuse_kernel::{
    FUSE_ASYNC_READ, FUSE_CACHE_SYMLINKS, FUSE_KERNEL_MINOR_VERSION, FUSE_KERNEL_VERSION,
    FUSE_NOTIFY_INVAL_INODE, FUSE_PARALLEL_DIROPS, fuse_batch_forget_in, fuse_dirent,
    fuse_forget_one, fuse_in_header, fuse_init_in, fuse_init_out, fuse_notify_inval_inode_out,
    fuse_opcode, fuse_out_header,
};
use zerocopy::{FromBytes, Immutable, IntoBytes, KnownLayout};

pub(crate) const REQUEST_CAPACITY: usize = 8192;
pub(crate) const MAX_READ: u32 = 128 * 1024;
pub(crate) const MAX_BACKGROUND: u16 = 16;

pub(crate) struct Request<'a> {
    pub(crate) header: fuse_in_header,
    pub(crate) body: &'a [u8],
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid FUSE frame")
}

impl Request<'_> {
    pub(crate) fn parse(frame: &[u8]) -> io::Result<Request<'_>> {
        let (header, body) = fuse_in_header::read_from_prefix(frame).map_err(|_| invalid())?;
        if usize::try_from(header.len).ok() != Some(frame.len()) {
            return Err(invalid());
        }
        Ok(Request { header, body })
    }

    pub(crate) fn arg<T: FromBytes + KnownLayout + Immutable>(&self) -> io::Result<T> {
        T::read_from_prefix(self.body)
            .map(|(arg, _)| arg)
            .map_err(|_| invalid())
    }

    pub(crate) fn name(&self) -> io::Result<&[u8]> {
        let Some((&0, name)) = self.body.split_last() else {
            return Err(invalid());
        };
        if name.is_empty() || name.contains(&0) {
            return Err(invalid());
        }
        Ok(name)
    }

    pub(crate) fn opcode(&self) -> Option<fuse_opcode> {
        fuse_opcode::try_from(self.header.opcode).ok()
    }

    pub(crate) fn forget_batch(&self) -> io::Result<impl Iterator<Item = fuse_forget_one> + '_> {
        let (batch, entries) =
            fuse_batch_forget_in::read_from_prefix(self.body).map_err(|_| invalid())?;
        let size = usize::try_from(batch.count)
            .ok()
            .and_then(|count| count.checked_mul(size_of::<fuse_forget_one>()))
            .ok_or_else(invalid)?;
        if entries.len() != size {
            return Err(invalid());
        }
        Ok(entries
            .chunks_exact(size_of::<fuse_forget_one>())
            .filter_map(|bytes| fuse_forget_one::read_from_bytes(bytes).ok()))
    }
}

pub(crate) fn init_reply(req: &Request<'_>) -> io::Result<fuse_init_out> {
    let init: fuse_init_in = req.arg()?;
    if init.major != FUSE_KERNEL_VERSION || init.minor < FUSE_KERNEL_MINOR_VERSION {
        return Err(invalid());
    }
    Ok(fuse_init_out {
        max_readahead: init.max_readahead.min(MAX_READ),
        flags: init.flags & (FUSE_ASYNC_READ | FUSE_PARALLEL_DIROPS | FUSE_CACHE_SYMLINKS),
        max_background: MAX_BACKGROUND,
        congestion_threshold: 12,
        max_write: 4096,
        time_gran: 1,
        ..fuse_init_out::default()
    })
}

fn write_frame(fd: impl AsFd, header: &fuse_out_header, body: &[u8]) -> io::Result<()> {
    let written = rustix::io::writev(fd, &[IoSlice::new(header.as_bytes()), IoSlice::new(body)])?;
    if written != header.len as usize {
        return Err(io::Error::new(
            io::ErrorKind::WriteZero,
            "short FUSE frame write",
        ));
    }
    Ok(())
}

pub(crate) fn reply(
    fd: impl AsFd,
    unique: u64,
    error: Option<rustix::io::Errno>,
    body: &[u8],
) -> io::Result<()> {
    let len = size_of::<fuse_out_header>()
        .checked_add(body.len())
        .and_then(|len| u32::try_from(len).ok())
        .ok_or_else(invalid)?;
    let header = fuse_out_header {
        len,
        error: error.map_or(0, |error| -error.raw_os_error()),
        unique,
    };
    write_frame(fd, &header, body)
}

pub(crate) fn push_dirent(
    buf: &mut Vec<u8>,
    limit: usize,
    ino: u64,
    next: u64,
    kind: u32,
    name: &[u8],
) -> bool {
    let Ok(namelen) = u32::try_from(name.len()) else {
        return false;
    };
    let Some(size) = size_of::<fuse_dirent>()
        .checked_add(name.len())
        .and_then(|size| size.checked_add(7))
        .map(|size| size & !7)
    else {
        return false;
    };
    let Some(end) = buf.len().checked_add(size) else {
        return false;
    };
    if end > limit {
        return false;
    }
    let entry = fuse_dirent {
        ino,
        off: next,
        namelen,
        typ: kind,
        name: [],
    };
    buf.extend_from_slice(entry.as_bytes());
    buf.extend_from_slice(name);
    buf.resize(end, 0);
    true
}

pub(crate) fn invalidate_inode(fd: impl AsFd, ino: u64) -> io::Result<()> {
    let body = fuse_notify_inval_inode_out {
        ino,
        off: 0,
        len: 0,
    };
    let header = fuse_out_header {
        len: u32::try_from(size_of::<fuse_out_header>() + size_of::<fuse_notify_inval_inode_out>())
            .map_err(|_| invalid())?,
        error: FUSE_NOTIFY_INVAL_INODE.cast_signed(),
        unique: 0,
    };
    write_frame(fd, &header, body.as_bytes())
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::mem::size_of;
    use std::os::unix::net::UnixStream;

    use polyfuse_kernel::{
        FUSE_ASYNC_READ, FUSE_CACHE_SYMLINKS, FUSE_DO_READDIRPLUS, FUSE_INIT,
        FUSE_NOTIFY_INVAL_INODE, FUSE_PARALLEL_DIROPS, fuse_batch_forget_in, fuse_dirent,
        fuse_forget_one, fuse_in_header, fuse_init_in, fuse_notify_inval_inode_out,
        fuse_out_header,
    };
    use zerocopy::{FromBytes, IntoBytes};

    use super::{Request, init_reply, invalidate_inode, push_dirent, reply};

    fn frame(opcode: u32, body: &[u8]) -> Vec<u8> {
        let header = fuse_in_header {
            len: u32::try_from(size_of::<fuse_in_header>() + body.len()).unwrap(),
            opcode,
            unique: 37,
            ..fuse_in_header::default()
        };
        [header.as_bytes(), body].concat()
    }

    #[test]
    fn framing_and_unaligned_arguments() {
        let init = fuse_init_in {
            major: 7,
            minor: 31,
            max_readahead: 1,
            flags: 0,
        };
        let encoded = frame(FUSE_INIT, init.as_bytes());
        let mut unaligned = vec![0];
        unaligned.extend_from_slice(&encoded);
        let req = Request::parse(&unaligned[1..]).unwrap();
        assert_eq!(req.header.unique, 37);
        assert_eq!(req.arg::<fuse_init_in>().unwrap().minor, 31);
        assert!(req.opcode().is_some());
        assert!(Request::parse(&encoded[..encoded.len() - 1]).is_err());
        assert!(Request::parse(&encoded[..10]).is_err());
        let mut extra = encoded.clone();
        extra.push(0);
        assert!(Request::parse(&extra).is_err());
        assert!(
            Request::parse(&frame(FUSE_INIT, b"short"))
                .unwrap()
                .arg::<fuse_init_in>()
                .is_err()
        );
    }

    #[test]
    fn names_and_batch_lengths_are_exact() {
        for (name, valid) in [
            (&b"name\0"[..], true),
            (b"\0", false),
            (b"name", false),
            (b"a\0b\0", false),
        ] {
            let bytes = frame(1, name);
            assert_eq!(Request::parse(&bytes).unwrap().name().is_ok(), valid);
        }
        let batch = fuse_batch_forget_in { count: 2, dummy: 0 };
        let a = fuse_forget_one {
            nodeid: 5,
            nlookup: 2,
        };
        let b = fuse_forget_one {
            nodeid: 8,
            nlookup: 3,
        };
        let body = [batch.as_bytes(), a.as_bytes(), b.as_bytes()].concat();
        let bytes = frame(42, &body);
        let req = Request::parse(&bytes).unwrap();
        let entries: Vec<_> = req.forget_batch().unwrap().collect();
        assert_eq!(
            entries
                .iter()
                .map(|entry| (entry.nodeid, entry.nlookup))
                .collect::<Vec<_>>(),
            [(5, 2), (8, 3)]
        );
        let bytes = frame(42, &body[..body.len() - 1]);
        assert!(Request::parse(&bytes).unwrap().forget_batch().is_err());
    }

    #[test]
    fn init_negotiates_only_supported_capabilities() {
        let supported = FUSE_ASYNC_READ | FUSE_PARALLEL_DIROPS | FUSE_CACHE_SYMLINKS;
        let mut init = fuse_init_in {
            major: 7,
            minor: 32,
            max_readahead: u32::MAX,
            flags: supported | FUSE_DO_READDIRPLUS,
        };
        let bytes = frame(FUSE_INIT, init.as_bytes());
        let out = init_reply(&Request::parse(&bytes).unwrap()).unwrap();
        assert_eq!(
            (
                out.major,
                out.minor,
                out.flags,
                out.max_background,
                out.time_gran
            ),
            (7, 31, supported, 16, 1)
        );
        init.flags = 0;
        let bytes = frame(FUSE_INIT, init.as_bytes());
        assert_eq!(
            init_reply(&Request::parse(&bytes).unwrap()).unwrap().flags,
            0
        );
        init.minor = 30;
        let bytes = frame(FUSE_INIT, init.as_bytes());
        assert!(init_reply(&Request::parse(&bytes).unwrap()).is_err());
        init.major = 8;
        let bytes = frame(FUSE_INIT, init.as_bytes());
        assert!(init_reply(&Request::parse(&bytes).unwrap()).is_err());
    }

    #[test]
    fn directory_entries_respect_limit_and_pad() {
        let mut bytes = Vec::new();
        assert!(!push_dirent(&mut bytes, 31, 4, 9, 8, b"abc"));
        assert!(bytes.is_empty());
        assert!(push_dirent(&mut bytes, 32, 4, 9, 8, b"abc"));
        let (entry, rest) = fuse_dirent::read_from_prefix(&bytes).unwrap();
        assert_eq!(
            (entry.ino, entry.off, entry.typ, entry.namelen),
            (4, 9, 8, 3)
        );
        assert_eq!(rest, b"abc\0\0\0\0\0");
        assert!(!push_dirent(&mut bytes, 32, 1, 2, 3, b"x"));
        assert_eq!(bytes.len(), 32);
    }

    #[test]
    fn reply_and_notification_have_kernel_framing() {
        let (mut reader, writer) = UnixStream::pair().unwrap();
        reply(&writer, 42, Some(rustix::io::Errno::NOENT), b"").unwrap();
        let mut bytes = [0; size_of::<fuse_out_header>()];
        reader.read_exact(&mut bytes).unwrap();
        let header = fuse_out_header::read_from_bytes(&bytes).unwrap();
        assert_eq!(
            (header.len, header.error, header.unique),
            (16, -rustix::io::Errno::NOENT.raw_os_error(), 42)
        );
        invalidate_inode(&writer, 99).unwrap();
        let mut bytes =
            [0; size_of::<fuse_out_header>() + size_of::<fuse_notify_inval_inode_out>()];
        reader.read_exact(&mut bytes).unwrap();
        let (header, body) = fuse_out_header::read_from_prefix(&bytes).unwrap();
        let body = fuse_notify_inval_inode_out::read_from_bytes(body).unwrap();
        assert_eq!(
            (header.len as usize, header.error, header.unique),
            (bytes.len(), FUSE_NOTIFY_INVAL_INODE.cast_signed(), 0)
        );
        assert_eq!((body.ino, body.off, body.len), (99, 0, 0));
    }
}
