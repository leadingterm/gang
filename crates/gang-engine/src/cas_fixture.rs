//! The controller's own CAS service over real gRPC, for the staging tests, on a store that can stop
//! serving.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use futures::stream;
use gang_reapi::build::bazel::remote::execution::v2::content_addressable_storage_server::ContentAddressableStorageServer;
use gang_spi::{BlobStream, ByteRange, ContentStore, EngineStore, PortError};
use gang_testkit::MemoryContentStore;
use gang_types::{Digest, NonZeroBytes};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tonic::transport::{Channel, Endpoint, Server};

use crate::{CasConfig, CasService, InflightBlobBudget};

/// A store that serves a number of reads and then fails every read, counting each request.
#[derive(Debug)]
struct RefusingStore {
    blobs: MemoryContentStore,
    serve_before_refusing: AtomicUsize,
    reads: AtomicUsize,
}

impl ContentStore for RefusingStore {
    async fn find_missing(
        &self,
        digests: &[Digest],
        missing: &mut Vec<Digest>,
    ) -> Result<(), PortError> {
        self.blobs.find_missing(digests, missing).await
    }

    async fn read(
        &self,
        digest: Digest,
        range: ByteRange,
    ) -> Result<Option<BlobStream>, PortError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        let served =
            self.serve_before_refusing
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                });
        if served.is_err() {
            return Err(PortError::unavailable("controller is shutting down"));
        }
        self.blobs.read(digest, range).await
    }

    async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
        self.blobs.write(digest, body).await
    }

    fn usage(&self) -> Option<EngineStore> {
        None
    }
}

/// A running CAS service and a connection to it.
pub(crate) struct CasFixture {
    store: Arc<RefusingStore>,
    channel: Channel,
    task: JoinHandle<()>,
}

impl CasFixture {
    pub(crate) async fn start() -> Result<Self, Box<dyn std::error::Error>> {
        let store = Arc::new(RefusingStore {
            blobs: MemoryContentStore::new(),
            serve_before_refusing: AtomicUsize::new(usize::MAX),
            reads: AtomicUsize::new(0),
        });
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let incoming = stream::unfold(listener, |listener| async move {
            let (connection, _) = listener.accept().await.ok()?;
            Some((Ok::<_, std::io::Error>(connection), listener))
        });
        let cas = CasService::new(
            Arc::clone(&store),
            InflightBlobBudget::new(NonZeroBytes::mib(64)),
            CasConfig::default(),
        );
        let task = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(ContentAddressableStorageServer::new(cas))
                .serve_with_incoming(incoming)
                .await;
        });
        let channel = Endpoint::from_shared(format!("http://{address}"))?
            .connect()
            .await?;
        Ok(Self {
            store,
            channel,
            task,
        })
    }

    pub(crate) fn insert(&self, bytes: impl Into<Bytes>) -> Digest {
        self.store.blobs.insert(bytes.into())
    }

    pub(crate) fn channel(&self) -> Channel {
        self.channel.clone()
    }

    /// Serves this many more reads, then refuses every read: a controller that goes away.
    pub(crate) fn refuse_after(&self, reads: usize) {
        self.store
            .serve_before_refusing
            .store(reads, Ordering::SeqCst);
    }

    /// Reads the service received, served or refused.
    pub(crate) fn reads(&self) -> usize {
        self.store.reads.load(Ordering::SeqCst)
    }
}

impl Drop for CasFixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}
