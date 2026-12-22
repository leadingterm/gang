//! A controller's blob reads over real gRPC, with the failures a controller can have.
//!
//! `gang-testkit` cannot hold it: it sits below `gang-reapi` in the workspace tiers.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use futures::stream::{self, BoxStream};
use gang_reapi::build::bazel::remote::execution::v2::content_addressable_storage_server::{
    ContentAddressableStorage, ContentAddressableStorageServer,
};
use gang_reapi::build::bazel::remote::execution::v2::{
    BatchReadBlobsRequest, BatchReadBlobsResponse, BatchUpdateBlobsRequest,
    BatchUpdateBlobsResponse, FindMissingBlobsRequest, FindMissingBlobsResponse,
    GetChunkMappingRequest, GetChunkMappingResponse, GetTreeRequest, GetTreeResponse,
    RegisterChunkMappingRequest, RegisterChunkMappingResponse, SpliceBlobRequest,
    SpliceBlobResponse, SplitBlobRequest, SplitBlobResponse, batch_read_blobs_response,
};
use gang_reapi::google::rpc::{Code, Status as RpcStatus};
use gang_reapi::{from_proto, to_proto};
use gang_types::Digest;
use parking_lot::Mutex;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tonic::transport::{Channel, Endpoint, Server};
use tonic::{Request, Response, Status, Streaming};

/// How the server answers a `BatchReadBlobs`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlobServerMode {
    /// Serves the blob, or reports it absent.
    Serve,
    /// Fails the read, as a controller that is shutting down does.
    Refuse,
    /// Does not answer until [`BlobServer::release`] is called.
    Hold,
    /// Serves bytes of the right size that do not hash to the digest.
    Corrupt,
}

#[derive(Debug)]
struct State {
    blobs: Mutex<HashMap<Digest, Bytes>>,
    mode: Mutex<BlobServerMode>,
    reads: AtomicUsize,
    released: watch::Sender<bool>,
}

/// A REAPI CAS server on a loopback port that answers only `BatchReadBlobs` and
/// `FindMissingBlobs`, over the blobs in [`BlobServer::blobs`].
#[derive(Debug)]
pub struct BlobServer {
    state: Arc<State>,
    channel: Channel,
    task: JoinHandle<()>,
}

impl BlobServer {
    /// Starts a server that serves, over a fresh connection per [`Self::connect`].
    ///
    /// # Errors
    ///
    /// Returns an error when the loopback port cannot be bound or reached.
    pub async fn start() -> Result<Self, Box<dyn std::error::Error>> {
        let state = Arc::new(State {
            blobs: Mutex::new(HashMap::new()),
            mode: Mutex::new(BlobServerMode::Serve),
            reads: AtomicUsize::new(0),
            released: watch::channel(false).0,
        });
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let incoming = stream::unfold(listener, |listener| async move {
            let (connection, _) = listener.accept().await.ok()?;
            Some((Ok::<_, std::io::Error>(connection), listener))
        });
        let service = ContentAddressableStorageServer::new(Service(Arc::clone(&state)));
        let task = tokio::spawn(async move {
            let _ = Server::builder()
                .add_service(service)
                .serve_with_incoming(incoming)
                .await;
        });
        let channel = Endpoint::from_shared(format!("http://{address}"))?
            .connect()
            .await?;
        Ok(Self {
            state,
            channel,
            task,
        })
    }

    /// Adds a blob to those the server holds.
    pub fn insert(&self, bytes: impl Into<Bytes>) -> Digest {
        let bytes = bytes.into();
        let digest = Digest::from_bytes(&bytes);
        self.state.blobs.lock().insert(digest, bytes);
        digest
    }

    /// A connection to the server.
    #[must_use]
    pub fn channel(&self) -> Channel {
        self.channel.clone()
    }

    /// Sets how later reads are answered.
    pub fn set_mode(&self, mode: BlobServerMode) {
        if mode == BlobServerMode::Hold {
            self.state.released.send_replace(false);
        }
        *self.state.mode.lock() = mode;
    }

    /// Answers the reads held in [`BlobServerMode::Hold`].
    pub fn release(&self) {
        self.state.released.send_replace(true);
    }

    /// Waits until `count` reads have arrived, at most 30 s.
    ///
    /// # Panics
    ///
    /// Panics when they do not arrive in time.
    pub async fn reads_reach(&self, count: usize) {
        let arrived = async {
            while self.reads() < count {
                tokio::task::yield_now().await;
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(30), arrived)
            .await
            .expect("the controller received the reads");
    }

    /// `BatchReadBlobs` requests received, answered or not.
    #[must_use]
    pub fn reads(&self) -> usize {
        self.state.reads.load(Ordering::SeqCst)
    }
}

impl Drop for BlobServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Service(Arc<State>);

fn ok_status() -> RpcStatus {
    RpcStatus {
        code: Code::Ok as i32,
        message: String::new(),
        details: Vec::new(),
    }
}

#[tonic::async_trait]
impl ContentAddressableStorage for Service {
    type GetTreeStream = BoxStream<'static, Result<GetTreeResponse, Status>>;
    type GetChunkMappingStream = BoxStream<'static, Result<GetChunkMappingResponse, Status>>;

    async fn find_missing_blobs(
        &self,
        request: Request<FindMissingBlobsRequest>,
    ) -> Result<Response<FindMissingBlobsResponse>, Status> {
        let mut missing_blob_digests = Vec::new();
        for proto in request.into_inner().blob_digests {
            let digest =
                from_proto(&proto).map_err(|error| Status::invalid_argument(error.to_string()))?;
            if !digest.is_empty() && !self.0.blobs.lock().contains_key(&digest) {
                missing_blob_digests.push(proto);
            }
        }
        Ok(Response::new(FindMissingBlobsResponse {
            missing_blob_digests,
        }))
    }

    async fn batch_read_blobs(
        &self,
        request: Request<BatchReadBlobsRequest>,
    ) -> Result<Response<BatchReadBlobsResponse>, Status> {
        self.0.reads.fetch_add(1, Ordering::SeqCst);
        let mode = *self.0.mode.lock();
        match mode {
            BlobServerMode::Refuse => {
                return Err(Status::unavailable("controller is shutting down"));
            }
            BlobServerMode::Hold => {
                let mut released = self.0.released.subscribe();
                let _ = released.wait_for(|released| *released).await;
            }
            BlobServerMode::Serve | BlobServerMode::Corrupt => {}
        }
        let mut responses = Vec::new();
        for proto in request.into_inner().digests {
            let digest =
                from_proto(&proto).map_err(|error| Status::invalid_argument(error.to_string()))?;
            let found = self.0.blobs.lock().get(&digest).cloned();
            let (data, status) = match found {
                Some(data) if mode == BlobServerMode::Corrupt => {
                    let mut wrong = data.to_vec();
                    if let Some(first) = wrong.first_mut() {
                        *first ^= 0xff;
                    }
                    (Bytes::from(wrong), ok_status())
                }
                Some(data) => (data, ok_status()),
                None => (
                    Bytes::new(),
                    RpcStatus {
                        code: Code::NotFound as i32,
                        message: format!("blob {digest} not found"),
                        details: Vec::new(),
                    },
                ),
            };
            responses.push(batch_read_blobs_response::Response {
                digest: Some(
                    to_proto(&digest).map_err(|error| Status::internal(error.to_string()))?,
                ),
                data,
                compressor: 0,
                status: Some(status),
            });
        }
        Ok(Response::new(BatchReadBlobsResponse { responses }))
    }

    async fn batch_update_blobs(
        &self,
        _request: Request<BatchUpdateBlobsRequest>,
    ) -> Result<Response<BatchUpdateBlobsResponse>, Status> {
        Err(Status::unimplemented("BatchUpdateBlobs"))
    }

    async fn get_tree(
        &self,
        _request: Request<GetTreeRequest>,
    ) -> Result<Response<Self::GetTreeStream>, Status> {
        Err(Status::unimplemented("GetTree"))
    }

    async fn split_blob(
        &self,
        _request: Request<SplitBlobRequest>,
    ) -> Result<Response<SplitBlobResponse>, Status> {
        Err(Status::unimplemented("SplitBlob"))
    }

    async fn get_chunk_mapping(
        &self,
        _request: Request<GetChunkMappingRequest>,
    ) -> Result<Response<Self::GetChunkMappingStream>, Status> {
        Err(Status::unimplemented("GetChunkMapping"))
    }

    async fn splice_blob(
        &self,
        _request: Request<SpliceBlobRequest>,
    ) -> Result<Response<SpliceBlobResponse>, Status> {
        Err(Status::unimplemented("SpliceBlob"))
    }

    async fn register_chunk_mapping(
        &self,
        _request: Request<Streaming<RegisterChunkMappingRequest>>,
    ) -> Result<Response<RegisterChunkMappingResponse>, Status> {
        Err(Status::unimplemented("RegisterChunkMapping"))
    }
}
