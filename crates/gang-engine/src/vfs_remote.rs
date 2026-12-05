//! Remote content leases and local immutable metadata for the VFS mount.

use std::collections::{HashMap, HashSet};
use std::fs::File;
use std::io;
use std::os::fd::{AsFd, BorrowedFd};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use gang_types::Digest;
use parking_lot::Mutex;
use rustix::fs::{self, OFlags};
use rustix::io::FdFlags;
use vfs_mount::{ContentLease, ContentLeases, ReadOnlyView, ViewError};
use vfs_view::{MountGeneration, NodeId};

use crate::vfs_manifest::LowerDirectory;
use crate::vfs_message::Message;
use crate::vfs_socket::PacketSocket;

pub(crate) struct Demand {
    max_nodes: usize,
    nodes: Mutex<HashSet<NodeId>>,
    executable_acquisitions: AtomicU64,
}

impl Demand {
    pub(crate) fn new(max_nodes: usize) -> Self {
        Self {
            max_nodes,
            nodes: Mutex::new(HashSet::new()),
            executable_acquisitions: AtomicU64::new(0),
        }
    }

    pub(crate) fn counts(&self) -> (u64, u64) {
        (
            self.nodes.lock().len() as u64,
            self.executable_acquisitions.load(Ordering::Relaxed),
        )
    }
}

pub(crate) struct RemoteView {
    root: Digest,
    directories: HashMap<Digest, LowerDirectory>,
    port: Arc<PacketSocket>,
    generation: MountGeneration,
    demand: Arc<Demand>,
}

impl RemoteView {
    pub(crate) fn new(
        root: Digest,
        directories: HashMap<Digest, LowerDirectory>,
        port: Arc<PacketSocket>,
        generation: MountGeneration,
        demand: Arc<Demand>,
    ) -> Self {
        Self {
            root,
            directories,
            port,
            generation,
            demand,
        }
    }
}

pub(crate) struct RemoteLease {
    file: File,
    _channel: PacketSocket,
}

impl ContentLease for RemoteLease {
    fn fd(&self) -> BorrowedFd<'_> {
        self.file.as_fd()
    }
}

fn protocol_error(message: &'static str) -> ViewError<io::Error> {
    ViewError::Backing(io::Error::new(io::ErrorKind::InvalidData, message))
}

impl ContentLeases for RemoteView {
    type ContentId = Digest;
    type Lease = RemoteLease;
    type Failure = io::Error;

    async fn acquire(
        &self,
        content: &Digest,
        executable: bool,
    ) -> Result<RemoteLease, ViewError<io::Error>> {
        let (local, peer) = PacketSocket::pair().map_err(ViewError::Backing)?;
        let channel = PacketSocket::new(local).map_err(ViewError::Backing)?;
        Message::Acquire {
            digest: *content,
            executable,
        }
        .send(&self.port, Some(peer.as_fd()))
        .await
        .map_err(ViewError::Backing)?;
        drop(peer);
        let packet = channel
            .recv()
            .await
            .map_err(ViewError::Backing)?
            .ok_or_else(|| protocol_error("lease reply ended unexpectedly"))?;
        let (message, fd) = Message::receive(packet).map_err(ViewError::Backing)?;
        match (message, fd) {
            (Message::Lease, Some(fd)) => {
                if !rustix::io::fcntl_getfd(&fd)
                    .map_err(|e| ViewError::Backing(e.into()))?
                    .contains(FdFlags::CLOEXEC)
                    || fs::fcntl_getfl(&fd)
                        .map_err(|e| ViewError::Backing(e.into()))?
                        .intersects(OFlags::ACCMODE | OFlags::PATH)
                {
                    return Err(protocol_error(
                        "lease descriptor is not close-on-exec and read-only",
                    ));
                }
                let file = File::from(fd);
                let metadata = file.metadata().map_err(ViewError::Backing)?;
                if !metadata.is_file() || metadata.len() != content.size() {
                    return Err(protocol_error(
                        "lease descriptor has invalid type or length",
                    ));
                }
                if executable {
                    self.demand
                        .executable_acquisitions
                        .fetch_add(1, Ordering::Relaxed);
                }
                Ok(RemoteLease {
                    file,
                    _channel: channel,
                })
            }
            (Message::Denied, None) => Err(ViewError::Denied),
            (Message::Interrupted, None) => Err(ViewError::Interrupted),
            (Message::Backing, None) => Err(ViewError::Backing(io::Error::other(
                "remote content acquisition failed",
            ))),
            _ => Err(protocol_error("invalid lease reply")),
        }
    }
}

impl ReadOnlyView for RemoteView {
    type DirectoryId = Digest;
    type Link = Box<[u8]>;

    fn root(&self) -> &Digest {
        &self.root
    }

    fn generation(&self) -> MountGeneration {
        self.generation
    }

    async fn resolve_directory(
        &self,
        directory: &Digest,
    ) -> Result<LowerDirectory, ViewError<io::Error>> {
        self.directories
            .get(directory)
            .cloned()
            .ok_or_else(|| protocol_error("missing directory digest"))
    }

    async fn readlink(&self, target: &Box<[u8]>) -> Result<Box<[u8]>, ViewError<io::Error>> {
        Ok(target.clone())
    }

    fn observe_demand(&self, node: NodeId) {
        let mut nodes = self.demand.nodes.lock();
        if nodes.len() < self.demand.max_nodes {
            nodes.insert(node);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::time::Duration;

    use vfs_view::NodeIds;

    use super::*;

    fn view(port: PacketSocket, demand: Arc<Demand>) -> RemoteView {
        RemoteView::new(
            Digest::new([1; 32], 5),
            HashMap::new(),
            Arc::new(port),
            MountGeneration::new(1, 1),
            demand,
        )
    }

    #[tokio::test]
    async fn lease_retains_reply_endpoint_and_read_only_bytes() -> io::Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let (client, server) = PacketSocket::pair()?;
            let server = PacketSocket::new(server)?;
            let demand = Arc::new(Demand::new(1));
            let view = view(PacketSocket::new(client)?, Arc::clone(&demand));
            let mut temp = tempfile::NamedTempFile::new()?;
            temp.write_all(b"hello")?;
            let file = File::open(temp.path())?;
            let (lease, responder) = tokio::join!(
                view.acquire(view.root(), true),
                async {
                    let (message, fd) = Message::receive(server.recv().await?.expect("acquisition"))?;
                    assert!(matches!(message, Message::Acquire { digest, executable: true } if digest == *view.root()));
                    let channel = PacketSocket::new(fd.expect("reply socket"))?;
                    Message::Lease.send(&channel, Some(file.as_fd())).await?;
                    Ok::<_, io::Error>(channel)
                }
            );
            let lease = Arc::new(lease.expect("lease"));
            let responder = responder?;
            let mut received = File::from(lease.fd().try_clone_to_owned()?);
            let mut bytes = Vec::new();
            received.read_to_end(&mut bytes)?;
            assert_eq!(bytes, b"hello");
            assert!(fs::fcntl_getfl(&received)?.intersection(OFlags::ACCMODE).is_empty());
            assert_eq!(demand.counts(), (0, 1));
            let retained = Arc::clone(&lease);
            drop(lease);
            let mut receive = std::pin::pin!(responder.recv());
            assert!(matches!(futures::poll!(receive.as_mut()), std::task::Poll::Pending));
            drop(retained);
            assert!(receive.await?.is_none());
            Ok(())
        }).await.expect("test timed out")
    }

    #[tokio::test]
    async fn denied_is_distinct_and_demand_is_deduplicated() -> io::Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            let (client, server) = PacketSocket::pair()?;
            let server = PacketSocket::new(server)?;
            let demand = Arc::new(Demand::new(2));
            let view = view(PacketSocket::new(client)?, Arc::clone(&demand));
            let mut nodes = NodeIds::new(view.generation());
            let node = nodes.allocate().expect("node");
            view.observe_demand(node);
            view.observe_demand(node);
            assert_eq!(demand.counts(), (1, 0));
            view.observe_demand(nodes.allocate().expect("second node"));
            view.observe_demand(nodes.allocate().expect("third node"));
            let (result, response) = tokio::join!(view.acquire(view.root(), true), async {
                let (_, fd) = Message::receive(server.recv().await?.expect("acquisition"))?;
                let channel = PacketSocket::new(fd.expect("reply socket"))?;
                Message::Denied.send(&channel, None).await
            });
            response?;
            assert!(matches!(result, Err(ViewError::Denied)));
            assert_eq!(demand.counts(), (2, 0));
            Ok(())
        })
        .await
        .expect("test timed out")
    }

    #[tokio::test]
    async fn rejects_writable_and_wrong_length_descriptors() -> io::Result<()> {
        tokio::time::timeout(Duration::from_secs(5), async {
            for writable in [true, false] {
                let (client, server) = PacketSocket::pair()?;
                let server = PacketSocket::new(server)?;
                let view = view(PacketSocket::new(client)?, Arc::new(Demand::new(1)));
                let file = tempfile::NamedTempFile::new()?;
                let read_only = File::open(file.path())?;
                let supplied = if writable { file.as_file() } else { &read_only };
                let (result, response) = tokio::join!(view.acquire(view.root(), false), async {
                    let (_, fd) = Message::receive(server.recv().await?.expect("acquisition"))?;
                    let channel = PacketSocket::new(fd.expect("reply socket"))?;
                    Message::Lease.send(&channel, Some(supplied.as_fd())).await
                });
                response?;
                assert!(matches!(result, Err(ViewError::Backing(error)) if error.kind() == io::ErrorKind::InvalidData));
            }
            Ok(())
        }).await.expect("test timed out")
    }
}
