//! `ByteStream` integration checks through the production HTTP/2 handoff transport.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt as _;
use gang_cas::{Compression, DEFAULT_ZSTD_LEVEL, ResourceName, compress_zstd};
use gang_reapi::google::bytestream::byte_stream_client::ByteStreamClient;
use gang_reapi::google::bytestream::{
    QueryWriteStatusRequest, QueryWriteStatusResponse, ReadRequest, WriteRequest,
};
use gang_spi::{BlobStream, PortError, UploadAppend, UploadSessionStore};
use gang_testkit::{MemoryContentStore, MemoryUploadSessionStore};
use gang_types::{Digest, NonZeroBytes};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tonic::transport::{Channel, Endpoint};
use tonic::{Code, Status};

use crate::ByteStreamService;
use crate::reapi_cas::InflightBlobBudget;

#[derive(Clone)]
struct AllowUploads;

impl gang_spi::RequestGate for AllowUploads {
    async fn admit(
        &self,
        _scope: gang_spi::RequestScope,
        _peer: &gang_spi::Peer,
        _parts: &mut http::request::Parts,
    ) -> Result<gang_spi::GateDecision, PortError> {
        Ok(gang_spi::GateDecision::Admit(gang_spi::Admitted::Anonymous))
    }
}

async fn handoff_service<S: UploadSessionStore>(
    store: Arc<MemoryContentStore>,
    sessions: Arc<S>,
) -> (
    Channel,
    crate::handoff::HandOff,
    oneshot::Sender<()>,
    JoinHandle<Result<(), PortError>>,
) {
    let service = ByteStreamService::with_defaults(
        store,
        sessions,
        InflightBlobBudget::new(NonZeroBytes::mib(1)),
    );
    let uploads = service.shutdown_handle();
    let router = tonic::service::Routes::new(service.into_server()).into_axum_router();
    let (connections, receiver) = tokio::sync::mpsc::unbounded_channel();
    let intake = connections.clone();
    let (stop, stopped) = oneshot::channel();
    let incoming = futures::stream::unfold(receiver, |mut receiver| async move {
        let connection = receiver.recv().await?;
        Some((connection, receiver))
    })
    .take_until(async {
        let _ = stopped.await;
    })
    .boxed();
    let handoff = crate::handoff::HandOff::new();
    let shutdown = crate::serve::ServeShutdown {
        ended: tokio::sync::mpsc::unbounded_channel().0,
        handoff: handoff.clone(),
        observations: None,
    };
    let task = tokio::spawn(async move {
        let _intake = intake;
        let tuning = gang_config::Http2Config::default();
        let result = crate::serve::serve(
            gang_spi::Listening {
                connections: incoming,
                gate: AllowUploads,
            },
            crate::serve::ScopedRoutes {
                shared: router,
                leader: axum::Router::new(),
            },
            &tuning,
            crate::transport::ListenerBudget::alone(
                &tuning,
                crate::serve::Listener::Public,
                tuning.max_connections,
                &opentelemetry::global::meter("gang.test"),
            )
            .expect("the default budget funds the default listener"),
            gang_clock::SystemClock::new(),
            shutdown,
        )
        .await;
        uploads.shutdown().await;
        result
    });
    let channel = Endpoint::from_static("http://controller")
        .connect_with_connector(tower::service_fn(move |_| {
            let (client, server) = tokio::io::duplex(64 * 1024);
            let result = connections.send(gang_spi::Accepted {
                connection: Box::new(server),
                peer: gang_spi::Peer::default(),
            });
            std::future::ready(
                result
                    .map(|()| hyper_util::rt::TokioIo::new(client))
                    .map_err(|_| {
                        std::io::Error::new(std::io::ErrorKind::BrokenPipe, "controller stopped")
                    }),
            )
        }))
        .await
        .expect("connect");
    (channel, handoff, stop, task)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PauseAt {
    Load,
    Append,
    Touch,
    Replay,
}

#[derive(Debug)]
struct PausedSessions {
    inner: Arc<MemoryUploadSessionStore>,
    at: PauseAt,
    armed: AtomicBool,
    entered: mpsc::UnboundedSender<()>,
    dropped: mpsc::UnboundedSender<()>,
    release: watch::Sender<bool>,
}

struct Paused(mpsc::UnboundedSender<()>);

impl Drop for Paused {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

impl PausedSessions {
    fn new(
        inner: Arc<MemoryUploadSessionStore>,
        at: PauseAt,
    ) -> (
        Arc<Self>,
        mpsc::UnboundedReceiver<()>,
        mpsc::UnboundedReceiver<()>,
    ) {
        let (entered, entries) = mpsc::unbounded_channel();
        let (dropped, drops) = mpsc::unbounded_channel();
        (
            Arc::new(Self {
                inner,
                at,
                armed: AtomicBool::new(true),
                entered,
                dropped,
                release: watch::channel(false).0,
            }),
            entries,
            drops,
        )
    }

    async fn pause(&self, at: PauseAt) {
        if self.at != at || !self.armed.swap(false, Ordering::AcqRel) {
            return;
        }
        let _paused = Paused(self.dropped.clone());
        let _ = self.entered.send(());
        let mut release = self.release.subscribe();
        let _ = release.wait_for(|released| *released).await;
    }
}

impl UploadSessionStore for PausedSessions {
    async fn load(
        &self,
        session: Digest,
        max_chunk: NonZeroUsize,
    ) -> Result<Option<BlobStream>, PortError> {
        self.pause(PauseAt::Load).await;
        let Some(mut prefix) = self.inner.load(session, max_chunk).await? else {
            return Ok(None);
        };
        if self.at == PauseAt::Replay && self.armed.swap(false, Ordering::AcqRel) {
            let entered = self.entered.clone();
            let dropped = self.dropped.clone();
            let release = self.release.subscribe();
            prefix.chunks = Box::pin(futures::stream::try_unfold(
                (prefix.chunks, Some((entered, dropped, release))),
                |(mut chunks, barrier)| async move {
                    if let Some((entered, dropped, mut release)) = barrier {
                        let _paused = Paused(dropped);
                        let _ = entered.send(());
                        let _ = release.wait_for(|released| *released).await;
                    }
                    chunks
                        .next()
                        .await
                        .transpose()
                        .map(|chunk| chunk.map(|bytes| (bytes, (chunks, None))))
                },
            ));
        }
        Ok(Some(prefix))
    }

    async fn append(
        &self,
        session: Digest,
        offset: u64,
        bytes: Bytes,
    ) -> Result<UploadAppend, PortError> {
        let has_data = !bytes.is_empty();
        let result = self.inner.append(session, offset, bytes).await?;
        if result == UploadAppend::Appended {
            self.pause(if has_data {
                PauseAt::Append
            } else {
                PauseAt::Touch
            })
            .await;
        }
        Ok(result)
    }

    async fn remove(&self, session: Digest) -> Result<(), PortError> {
        self.inner.remove(session).await
    }

    async fn remove_if_unchanged(&self, session: Digest, offset: u64) -> Result<(), PortError> {
        self.inner.remove_if_unchanged(session, offset).await
    }
}

#[tokio::test]
async fn duplicate_resume_succeeds_after_commit_and_session_cleanup() {
    tokio::time::timeout(Duration::from_secs(10), async {
        for compression in [Compression::Identity, Compression::Zstd] {
            let store = Arc::new(MemoryContentStore::new());
            let sessions = Arc::new(MemoryUploadSessionStore::default());
            let (old, old_handoff, old_stop, old_task) =
                handoff_service(Arc::clone(&store), Arc::clone(&sessions)).await;
            let (next, handoff, stop, task) = handoff_service(Arc::clone(&store), sessions).await;
            let mut old = ByteStreamClient::new(old);
            let mut next = ByteStreamClient::new(next);
            let payload = Bytes::from(vec![0x42; 107]);
            let (prefix, suffix) = upload_parts(compression, &payload);
            let digest = Digest::from_bytes(&payload);
            let name = ResourceName::upload("", "lost-response", compression, digest)
                .expect("name")
                .to_string();
            old.write(futures::stream::iter([WriteRequest {
                resource_name: name.clone(),
                write_offset: 0,
                finish_write: false,
                data: prefix,
            }]))
            .await
            .expect("partial");
            let finish = WriteRequest {
                resource_name: name,
                write_offset: 5,
                finish_write: true,
                data: suffix,
            };
            next.write(futures::stream::iter([finish.clone()]))
                .await
                .expect("commit on replacement");
            // REAPI remote_execution.proto's compressed-blob contract also covers a duplicate
            // that completes on another controller while the original client retries.
            let duplicate = old
                .write(futures::stream::iter([finish]))
                .await
                .expect("already committed resume must succeed")
                .into_inner();
            assert_eq!(
                duplicate.committed_size,
                match compression {
                    Compression::Identity => 107,
                    Compression::Zstd => -1,
                }
            );
            assert_readable(&mut old, digest, &payload).await;
            old_handoff.begin();
            old_stop.send(()).expect("stop old");
            old_task.await.expect("join old").expect("drain old");
            handoff.begin();
            stop.send(()).expect("stop");
            task.await.expect("join").expect("drain");
        }
    })
    .await
    .expect("duplicate resume deadline");
}

#[tokio::test]
async fn cancelled_write_reloads_its_durable_offset_on_the_same_controller() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let store = Arc::new(MemoryContentStore::new());
        let (sessions, mut entered, mut dropped) =
            PausedSessions::new(Arc::default(), PauseAt::Append);
        let (channel, handoff, stop, task) = handoff_service(Arc::clone(&store), sessions).await;
        let mut client = ByteStreamClient::new(channel.clone());
        let payload = Bytes::from_static(b"cancelled-after-durable-append");
        let digest = Digest::from_bytes(&payload);
        let name = ResourceName::upload("", "cancelled", Compression::Identity, digest)
            .expect("name")
            .to_string();
        let mut uploading = ByteStreamClient::new(channel);
        let first = WriteRequest {
            resource_name: name.clone(),
            write_offset: 0,
            finish_write: false,
            data: payload.slice(..5),
        };
        let write = tokio::spawn(async move {
            uploading
                .write(
                    futures::stream::once(std::future::ready(first))
                        .chain(futures::stream::pending()),
                )
                .await
        });
        entered
            .recv()
            .await
            .expect("append did not reach its barrier");
        write.abort();
        assert!(write.await.expect_err("write was cancelled").is_cancelled());
        dropped
            .recv()
            .await
            .expect("server did not cancel the pending append response");
        let status = client
            .query_write_status(QueryWriteStatusRequest {
                resource_name: name.clone(),
            })
            .await
            .expect("durable status")
            .into_inner();
        assert_eq!(status.committed_size, 5);
        client
            .write(futures::stream::iter([WriteRequest {
                resource_name: name,
                write_offset: 5,
                finish_write: true,
                data: payload.slice(5..),
            }]))
            .await
            .expect("resume must use the durable offset");
        assert_eq!(store.get_bytes(digest), Some(payload));
        handoff.begin();
        stop.send(()).expect("stop");
        task.await.expect("join").expect("drain");
    })
    .await
    .expect("cancellation deadline");
}

#[tokio::test]
async fn committed_blob_remains_complete_when_staging_disappears_during_status_query() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let store = Arc::new(MemoryContentStore::new());
        let sessions = Arc::new(MemoryUploadSessionStore::default());
        let (old, old_handoff, old_stop, old_task) =
            handoff_service(Arc::clone(&store), Arc::clone(&sessions)).await;
        let mut old = ByteStreamClient::new(old);
        let payload = Bytes::from_static(b"concurrent-cas-publication");
        let digest = Digest::from_bytes(&payload);
        let name = ResourceName::upload("", "commit-race", Compression::Identity, digest)
            .expect("name")
            .to_string();
        old.write(futures::stream::iter([WriteRequest {
            resource_name: name.clone(),
            write_offset: 0,
            finish_write: false,
            data: payload.slice(..5),
        }]))
        .await
        .expect("partial");
        let (paused, mut entered, _dropped) = PausedSessions::new(sessions, PauseAt::Load);
        let (next, handoff, stop, task) =
            handoff_service(Arc::clone(&store), Arc::clone(&paused)).await;
        let queried = name.clone();
        let status = tokio::spawn(async move {
            ByteStreamClient::new(next)
                .query_write_status(QueryWriteStatusRequest {
                    resource_name: queried,
                })
                .await
        });
        entered.recv().await.expect("status did not reach staging");
        old.write(futures::stream::iter([WriteRequest {
            resource_name: name,
            write_offset: 5,
            finish_write: true,
            data: payload.slice(5..),
        }]))
        .await
        .expect("commit while query is paused");
        paused.release.send_replace(true);
        let status = status
            .await
            .expect("query task")
            .expect("committed blob was lost during cleanup")
            .into_inner();
        assert!(status.complete);
        assert_eq!(
            status.committed_size,
            i64::try_from(payload.len()).expect("length")
        );
        old_handoff.begin();
        old_stop.send(()).expect("stop old");
        old_task.await.expect("join old").expect("drain old");
        handoff.begin();
        stop.send(()).expect("stop");
        task.await.expect("join").expect("drain");
    })
    .await
    .expect("publication deadline");
}

#[tokio::test]
async fn inflight_upload_completes_during_controller_handoff() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let store = Arc::new(MemoryContentStore::new());
        let sessions = Arc::new(MemoryUploadSessionStore::default());
        let (old, handoff, stop, old_task) =
            handoff_service(Arc::clone(&store), Arc::clone(&sessions)).await;
        let mut status_client = ByteStreamClient::new(old.clone());
        let payload = Bytes::from(vec![0x42; 107]);
        let digest = Digest::from_bytes(&payload);
        let name = ResourceName::upload("", "inflight", Compression::Identity, digest)
            .expect("resource")
            .to_string();
        let (chunks, receiver) = tokio::sync::mpsc::channel(2);
        chunks
            .send(WriteRequest {
                resource_name: name.clone(),
                write_offset: 0,
                finish_write: false,
                data: payload.slice(..5),
            })
            .await
            .expect("first chunk");
        let writing = tokio::spawn(async move {
            ByteStreamClient::new(old)
                .write(tokio_stream::wrappers::ReceiverStream::new(receiver))
                .await
        });
        loop {
            match query_status(&mut status_client, &name).await {
                Ok(status) if status.committed_size == 5 => break,
                Ok(_) => {}
                Err(status) => panic!("query active upload: {status}"),
            }
        }
        handoff.begin();
        assert!(
            !handoff.public_complete(),
            "held Write must block handoff completion"
        );
        stop.send(()).expect("stop intake");
        // Keep the upload held until this channel has processed retirement. Closing intake
        // alone cannot close an established connection or reject a new stream on it.
        loop {
            match query_status(&mut status_client, &name).await {
                Err(status) if matches!(status.code(), Code::Unavailable | Code::Cancelled) => {
                    break;
                }
                Ok(_) => {}
                Err(status) => panic!("retirement probe: {status}"),
            }
        }
        let (next, next_handoff, next_stop, next_task) =
            handoff_service(Arc::clone(&store), Arc::clone(&sessions)).await;
        chunks
            .send(WriteRequest {
                resource_name: name,
                write_offset: 5,
                finish_write: true,
                data: payload.slice(5..),
            })
            .await
            .expect("finish original stream");
        drop(chunks);
        let written = writing
            .await
            .expect("join upload")
            .expect("inflight upload must complete")
            .into_inner();
        assert_eq!(
            written.committed_size,
            i64::try_from(payload.len()).expect("size")
        );
        let mut next = ByteStreamClient::new(next);
        assert_readable(&mut next, digest, &payload).await;
        let missing = next
            .query_write_status(QueryWriteStatusRequest {
                resource_name: ResourceName::upload(
                    "",
                    "never-reached",
                    Compression::Identity,
                    Digest::from_bytes(b"missing"),
                )
                .expect("name")
                .to_string(),
            })
            .await
            .expect("unknown resource")
            .into_inner();
        assert_eq!(missing.committed_size, 0);
        assert!(!missing.complete);
        old_task.await.expect("join old").expect("drain old");
        next_handoff.begin();
        next_stop.send(()).expect("stop next");
        next_task.await.expect("join next").expect("drain next");
    })
    .await
    .expect("handoff deadline");
}

#[tokio::test]
async fn refused_first_write_restarts_on_successor() {
    tokio::time::timeout(Duration::from_secs(10), async {
        for compression in [Compression::Identity, Compression::Zstd] {
            let store = Arc::new(MemoryContentStore::new());
            let sessions = Arc::new(MemoryUploadSessionStore::default());
            let (old, handoff, stop, task) =
                handoff_service(Arc::clone(&store), Arc::clone(&sessions)).await;
            let payload = Bytes::from_static(b"first-write-refused-during-handoff");
            let digest = Digest::from_bytes(&payload);
            let name = ResourceName::upload("", "refused", compression, digest)
                .expect("name")
                .to_string();
            let wire = match compression {
                Compression::Identity => payload.clone(),
                Compression::Zstd => compress_zstd(&payload, DEFAULT_ZSTD_LEVEL).expect("compress"),
            };
            handoff.begin();
            stop.send(()).expect("stop old");
            task.await.expect("join old").expect("drain old");
            let error = ByteStreamClient::new(old)
                .write(futures::stream::iter([WriteRequest {
                    resource_name: name.clone(),
                    write_offset: 0,
                    finish_write: true,
                    data: wire.clone(),
                }]))
                .await
                .expect_err("retired controller must refuse the write");
            assert!(matches!(error.code(), Code::Unavailable | Code::Cancelled));
            assert!(
                sessions
                    .load(Digest::from_bytes(name.as_bytes()), NonZeroUsize::MIN)
                    .await
                    .expect("load session")
                    .is_none()
            );

            let (next, handoff, stop, task) =
                handoff_service(Arc::clone(&store), Arc::clone(&sessions)).await;
            let mut next = ByteStreamClient::new(next);
            let status = query_status(&mut next, &name)
                .await
                .expect("missing upload status");
            assert_eq!(status.committed_size, 0);
            assert!(!status.complete);
            next.write(futures::stream::iter([WriteRequest {
                resource_name: name,
                write_offset: status.committed_size,
                finish_write: true,
                data: wire,
            }]))
            .await
            .expect("retry upload");
            assert_readable(&mut next, digest, &payload).await;
            handoff.begin();
            stop.send(()).expect("stop next");
            task.await.expect("join next").expect("drain next");
        }
    })
    .await
    .expect("handoff deadline");
}

#[tokio::test]
async fn resumable_upload_survives_controller_handoff() {
    tokio::time::timeout(Duration::from_secs(10), async {
        for compression in [Compression::Identity, Compression::Zstd] {
            assert_resumption(compression).await;
        }
    })
    .await
    .expect("handoff deadline");
}

async fn assert_resumption(compression: Compression) {
    let store = Arc::new(MemoryContentStore::new());
    let sessions = Arc::new(MemoryUploadSessionStore::default());
    let (old, handoff, stop, old_task) =
        handoff_service(Arc::clone(&store), Arc::clone(&sessions)).await;
    let mut old = ByteStreamClient::new(old);
    let payload = Bytes::from(vec![0x42; 107]);
    let (prefix, suffix) = upload_parts(compression, &payload);
    let digest = Digest::from_bytes(&payload);
    let name = ResourceName::upload("", "handoff", compression, digest)
        .expect("resource")
        .to_string();
    let partial = old
        .write(futures::stream::iter([WriteRequest {
            resource_name: name.clone(),
            write_offset: 0,
            finish_write: false,
            data: prefix,
        }]))
        .await
        .expect("partial upload")
        .into_inner();
    assert_eq!(partial.committed_size, 5);
    handoff.begin();
    stop.send(()).expect("stop old");
    old_task.await.expect("join old").expect("drain old");
    let (next, next_handoff, next_stop, next_task) =
        handoff_service(Arc::clone(&store), Arc::clone(&sessions)).await;
    let mut next = ByteStreamClient::new(next);
    let status = next
        .query_write_status(QueryWriteStatusRequest {
            resource_name: name.clone(),
        })
        .await
        .expect("replacement must retain the accepted upload")
        .into_inner();
    assert_eq!(status.committed_size, 5);
    assert!(!status.complete);
    next.write(futures::stream::iter([
        WriteRequest {
            resource_name: name.clone(),
            write_offset: 5,
            finish_write: false,
            data: suffix.slice(..3),
        },
        WriteRequest {
            resource_name: String::new(),
            write_offset: 8,
            finish_write: true,
            data: suffix.slice(3..),
        },
    ]))
    .await
    .expect("resume on replacement");
    assert_readable(&mut next, digest, &payload).await;
    assert!(
        gang_spi::UploadSessionStore::load(
            sessions.as_ref(),
            Digest::from_bytes(name.as_bytes()),
            NonZeroUsize::MIN,
        )
        .await
        .expect("staging lookup")
        .is_none(),
        "commit must clean staging"
    );
    let complete = next
        .query_write_status(QueryWriteStatusRequest {
            resource_name: name,
        })
        .await
        .expect("committed status")
        .into_inner();
    assert!(complete.complete);
    assert_eq!(complete.committed_size, 107);
    next_handoff.begin();
    next_stop.send(()).expect("stop next");
    next_task.await.expect("join next").expect("drain next");
}

async fn assert_readable(client: &mut ByteStreamClient<Channel>, digest: Digest, expected: &[u8]) {
    let mut read = client
        .read(ReadRequest {
            resource_name: ResourceName::blob("", Compression::Identity, digest)
                .expect("blob")
                .to_string(),
            read_offset: 0,
            read_limit: 0,
        })
        .await
        .expect("immediately readable from successor")
        .into_inner();
    let mut bytes = Vec::with_capacity(expected.len());
    while let Some(frame) = read.message().await.expect("read frame") {
        bytes.extend_from_slice(&frame.data);
    }
    assert_eq!(bytes, expected);
}

async fn query_status(
    client: &mut ByteStreamClient<Channel>,
    name: &str,
) -> Result<QueryWriteStatusResponse, Status> {
    Ok(client
        .query_write_status(QueryWriteStatusRequest {
            resource_name: name.to_owned(),
        })
        .await?
        .into_inner())
}

fn upload_parts(compression: Compression, payload: &Bytes) -> (Bytes, Bytes) {
    match compression {
        Compression::Identity => (payload.slice(..5), payload.slice(5..)),
        Compression::Zstd => (
            compress_zstd(&payload[..5], DEFAULT_ZSTD_LEVEL).expect("compress prefix"),
            compress_zstd(&payload[5..], DEFAULT_ZSTD_LEVEL).expect("compress suffix"),
        ),
    }
}

#[tokio::test]
async fn compressed_header_resumes_from_decoded_zero_after_handoff() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let store = Arc::new(MemoryContentStore::new());
        let sessions = Arc::new(MemoryUploadSessionStore::default());
        let (old, handoff, stop, task) =
            handoff_service(Arc::clone(&store), Arc::clone(&sessions)).await;
        let mut old = ByteStreamClient::new(old);
        let payload = Bytes::from(vec![0x43; 107]);
        let digest = Digest::from_bytes(&payload);
        let wire = compress_zstd(&payload, DEFAULT_ZSTD_LEVEL).expect("compress");
        let name = ResourceName::upload("", "header", Compression::Zstd, digest)
            .expect("name")
            .to_string();
        old.write(futures::stream::iter([WriteRequest {
            resource_name: name.clone(),
            write_offset: 0,
            finish_write: false,
            data: wire.slice(..5),
        }]))
        .await
        .expect("partial header");
        handoff.begin();
        stop.send(()).expect("stop");
        task.await.expect("join").expect("drain");
        let (next, handoff, stop, task) = handoff_service(store, Arc::clone(&sessions)).await;
        let mut next = ByteStreamClient::new(next);
        let status = query_status(&mut next, &name)
            .await
            .expect("known compressed header");
        assert_eq!(status.committed_size, 0);
        assert!(!status.complete);
        next.write(futures::stream::iter([
            WriteRequest {
                resource_name: name.clone(),
                write_offset: 0,
                finish_write: false,
                data: wire.slice(..5),
            },
            WriteRequest {
                resource_name: String::new(),
                write_offset: 5,
                finish_write: true,
                data: wire.slice(5..),
            },
        ]))
        .await
        .expect("restart compression at decoded zero");
        assert_readable(&mut next, digest, &payload).await;
        assert!(
            sessions
                .load(
                    Digest::from_bytes(name.as_bytes()),
                    NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1)
                )
                .await
                .expect("session cleanup")
                .is_none()
        );
        handoff.begin();
        stop.send(()).expect("stop");
        task.await.expect("join").expect("drain");
    })
    .await
    .expect("header resume deadline");
}

#[tokio::test]
async fn rejected_upload_cleans_staging_without_publishing_cas() {
    tokio::time::timeout(Duration::from_secs(10), async {
        for compression in [Compression::Identity, Compression::Zstd] {
            let store = Arc::new(MemoryContentStore::new());
            let sessions = Arc::new(MemoryUploadSessionStore::default());
            let (channel, handoff, stop, task) =
                handoff_service(Arc::clone(&store), Arc::clone(&sessions)).await;
            let mut client = ByteStreamClient::new(channel);
            let payload = Bytes::from_static(b"digest-mismatch");
            let digest = Digest::new([0x11; 32], payload.len() as u64);
            let data = match compression {
                Compression::Identity => payload,
                Compression::Zstd => compress_zstd(&payload, DEFAULT_ZSTD_LEVEL).expect("compress"),
            };
            let name = ResourceName::upload("", "rejected", compression, digest)
                .expect("name")
                .to_string();
            let error = client
                .write(futures::stream::iter([WriteRequest {
                    resource_name: name.clone(),
                    write_offset: 0,
                    finish_write: true,
                    data,
                }]))
                .await
                .expect_err("reject wrong SHA-256");
            assert_eq!(error.code(), Code::InvalidArgument);
            assert!(store.get_bytes(digest).is_none());
            assert!(
                sessions
                    .load(
                        Digest::from_bytes(name.as_bytes()),
                        NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1)
                    )
                    .await
                    .expect("lookup")
                    .is_none()
            );
            let status = query_status(&mut client, &name)
                .await
                .expect("rejected session was removed");
            assert_eq!(status.committed_size, 0);
            assert!(!status.complete);
            handoff.begin();
            stop.send(()).expect("stop");
            task.await.expect("join").expect("drain");
        }
    })
    .await
    .expect("rejection deadline");
}

#[tokio::test]
async fn concurrent_commit_completes_an_open_partial_upload() {
    tokio::time::timeout(Duration::from_secs(10), async {
        for compression in [Compression::Identity, Compression::Zstd] {
            let store = Arc::new(MemoryContentStore::new());
            let sessions = Arc::new(MemoryUploadSessionStore::default());
            let (paused, mut entered, _dropped) =
                PausedSessions::new(Arc::clone(&sessions), PauseAt::Append);
            let (old, old_handoff, old_stop, old_task) =
                handoff_service(Arc::clone(&store), Arc::clone(&paused)).await;
            let (next, handoff, stop, task) = handoff_service(store, sessions).await;
            let payload = Bytes::from(vec![0x45; 107]);
            let digest = Digest::from_bytes(&payload);
            let (prefix, suffix) = upload_parts(compression, &payload);
            let name = ResourceName::upload("", "concurrent", compression, digest)
                .expect("name")
                .to_string();
            let first = WriteRequest {
                resource_name: name.clone(),
                write_offset: 0,
                finish_write: false,
                data: prefix,
            };
            let original = tokio::spawn(async move {
                ByteStreamClient::new(old)
                    .write(futures::stream::iter([first]))
                    .await
            });
            entered
                .recv()
                .await
                .expect("original prefix was not staged");
            let mut next = ByteStreamClient::new(next);
            next.write(futures::stream::iter([WriteRequest {
                resource_name: name,
                write_offset: 5,
                finish_write: true,
                data: suffix,
            }]))
            .await
            .expect("concurrent commit");
            paused.release.send_replace(true);
            let response = original
                .await
                .expect("join original")
                .expect("original success")
                .into_inner();
            assert_eq!(
                response.committed_size,
                match compression {
                    Compression::Identity => 107,
                    Compression::Zstd => -1,
                }
            );
            assert_readable(&mut next, digest, &payload).await;
            old_handoff.begin();
            old_stop.send(()).expect("stop old");
            old_task.await.expect("join old").expect("drain old");
            handoff.begin();
            stop.send(()).expect("stop");
            task.await.expect("join").expect("drain");
        }
    })
    .await
    .expect("concurrent completion deadline");
}

#[tokio::test]
async fn closed_nonfinal_upload_resumes_with_its_last_byte() {
    tokio::time::timeout(Duration::from_secs(10), async {
        for compression in [Compression::Identity, Compression::Zstd] {
            let store = Arc::new(MemoryContentStore::new());
            let sessions = Arc::new(MemoryUploadSessionStore::default());
            let (channel, handoff, stop, task) =
                handoff_service(Arc::clone(&store), sessions).await;
            let mut client = ByteStreamClient::new(channel);
            let payload = Bytes::from_static(b"fully-staged-finalization");
            let digest = Digest::from_bytes(&payload);
            let name = ResourceName::upload("", "fully-staged", compression, digest)
                .expect("name")
                .to_string();
            let data = match compression {
                Compression::Identity => payload.clone(),
                Compression::Zstd => compress_zstd(&payload, DEFAULT_ZSTD_LEVEL).expect("compress"),
            };
            let staged = client
                .write(futures::stream::iter([WriteRequest {
                    resource_name: name.clone(),
                    write_offset: 0,
                    finish_write: false,
                    data,
                }]))
                .await
                .expect("stage complete prefix")
                .into_inner();
            assert_eq!(
                staged.committed_size,
                i64::try_from(digest.size() - 1).expect("size")
            );
            let status = query_status(&mut client, &name)
                .await
                .expect("staged status");
            assert_eq!(
                status.committed_size,
                i64::try_from(digest.size() - 1).expect("size")
            );
            assert!(!status.complete);
            client
                .write(futures::stream::iter([WriteRequest {
                    resource_name: name,
                    write_offset: i64::try_from(digest.size() - 1).expect("size"),
                    finish_write: true,
                    data: match compression {
                        Compression::Identity => payload.slice(payload.len() - 1..),
                        Compression::Zstd => {
                            compress_zstd(&payload[payload.len() - 1..], DEFAULT_ZSTD_LEVEL)
                                .expect("compress final byte")
                        }
                    },
                }]))
                .await
                .expect("resume final byte must succeed");
            assert_readable(&mut client, digest, &payload).await;
            handoff.begin();
            stop.send(()).expect("stop");
            task.await.expect("join").expect("drain");
        }
    })
    .await
    .expect("finalization deadline");
}

#[tokio::test]
async fn legacy_full_prefix_supports_direct_finalization_and_status_publication() {
    tokio::time::timeout(Duration::from_secs(10), async {
        for compression in [Compression::Identity, Compression::Zstd] {
            for query_first in [false, true] {
                let store = Arc::new(MemoryContentStore::new());
                let sessions = Arc::new(MemoryUploadSessionStore::default());
                let (channel, handoff, stop, task) =
                    handoff_service(Arc::clone(&store), Arc::clone(&sessions)).await;
                let mut client = ByteStreamClient::new(channel);
                let payload = Bytes::from_static(b"legacy-full-prefix");
                let digest = Digest::from_bytes(&payload);
                let name = ResourceName::upload("", "legacy", compression, digest)
                    .expect("name")
                    .to_string();
                let session = Digest::from_bytes(name.as_bytes());
                assert_eq!(
                    sessions
                        .append(session, 0, payload.clone())
                        .await
                        .expect("seed legacy prefix"),
                    UploadAppend::Appended
                );
                if query_first {
                    let status = query_status(&mut client, &name)
                        .await
                        .expect("publish legacy prefix");
                    assert_eq!(
                        status.committed_size,
                        i64::try_from(digest.size()).expect("size")
                    );
                    assert!(status.complete);
                } else {
                    client
                        .write(futures::stream::iter([WriteRequest {
                            resource_name: name.clone(),
                            write_offset: i64::try_from(digest.size()).expect("size"),
                            finish_write: true,
                            data: Bytes::new(),
                        }]))
                        .await
                        .expect("empty finalization publishes legacy session");
                }
                assert_readable(&mut client, digest, &payload).await;
                assert!(
                    sessions
                        .load(
                            session,
                            NonZeroUsize::MIN.saturating_add(gang_cas::STREAM_CHUNK_BYTES - 1)
                        )
                        .await
                        .expect("cleanup")
                        .is_none()
                );
                let status = query_status(&mut client, &name)
                    .await
                    .expect("committed status");
                assert!(status.complete);
                assert_eq!(
                    status.committed_size,
                    i64::try_from(digest.size()).expect("size")
                );
                handoff.begin();
                stop.send(()).expect("stop");
                task.await.expect("join").expect("drain");
            }
        }
    })
    .await
    .expect("legacy prefix deadline");
}

#[tokio::test]
async fn cancelled_legacy_publication_preserves_the_full_prefix() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let store = Arc::new(MemoryContentStore::new());
        let sessions = Arc::new(MemoryUploadSessionStore::default());
        let payload = Bytes::from_static(b"legacy-cancelled-publication");
        let digest = Digest::from_bytes(&payload);
        let name = ResourceName::upload("", "legacy-cancel", Compression::Identity, digest)
            .expect("name")
            .to_string();
        let session = Digest::from_bytes(name.as_bytes());
        sessions
            .append(session, 0, payload.clone())
            .await
            .expect("seed prefix");
        let (paused, mut entered, mut dropped) =
            PausedSessions::new(Arc::clone(&sessions), PauseAt::Replay);
        let (channel, handoff, stop, task) = handoff_service(Arc::clone(&store), paused).await;
        let mut client = ByteStreamClient::new(channel.clone());
        let queried = name.clone();
        let querying = tokio::spawn(async move {
            query_status(&mut ByteStreamClient::new(channel), &queried).await
        });
        entered
            .recv()
            .await
            .expect("publication reached prefix read");
        assert!(!store.contains(digest), "CAS must still be unpublished");
        querying.abort();
        assert!(querying.await.expect_err("cancel query").is_cancelled());
        dropped.recv().await.expect("server cancelled publication");
        let prefix = sessions
            .load(session, NonZeroUsize::MIN)
            .await
            .expect("load")
            .expect("cancellation preserves durable session");
        assert_eq!(prefix.size, digest.size());
        assert_eq!(prefix.collect().await.expect("prefix"), payload);
        let status = query_status(&mut client, &name)
            .await
            .expect("retry publication");
        assert!(status.complete);
        assert_eq!(
            status.committed_size,
            i64::try_from(digest.size()).expect("size")
        );
        assert!(
            sessions
                .load(session, NonZeroUsize::MIN)
                .await
                .expect("cleanup")
                .is_none()
        );
        assert_readable(&mut client, digest, &payload).await;
        handoff.begin();
        stop.send(()).expect("stop");
        task.await.expect("join").expect("drain");
    })
    .await
    .expect("cancelled publication deadline");
}

#[tokio::test]
async fn stale_rejection_preserves_another_writers_progress() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let store = Arc::new(MemoryContentStore::new());
        let sessions = Arc::new(MemoryUploadSessionStore::default());
        let (paused, mut entered, _) = PausedSessions::new(Arc::clone(&sessions), PauseAt::Touch);
        let (old, old_handoff, old_stop, old_task) =
            handoff_service(Arc::clone(&store), Arc::clone(&paused)).await;
        let (next, handoff, stop, task) = handoff_service(store, sessions).await;
        let mut next = ByteStreamClient::new(next);
        let payload = Bytes::from_static(b"prefix-progress-owned-by-writer-b");
        let digest = Digest::from_bytes(&payload);
        let name = ResourceName::upload("", "stale-rejection", Compression::Identity, digest)
            .expect("name")
            .to_string();
        next.write(futures::stream::iter([WriteRequest {
            resource_name: name.clone(),
            write_offset: 0,
            finish_write: false,
            data: payload.slice(..5),
        }]))
        .await
        .expect("seed K=5");
        // Both A and B resume at K=5. Hold A after it observes and touches K, before validation.
        let request = WriteRequest {
            resource_name: name.clone(),
            write_offset: 5,
            finish_write: true,
            data: Bytes::new(),
        };
        let rejected = tokio::spawn(async move {
            ByteStreamClient::new(old)
                .write(futures::stream::iter([request]))
                .await
        });
        entered.recv().await.expect("A did not reach K");
        next.write(futures::stream::iter([WriteRequest {
            resource_name: name.clone(),
            write_offset: 5,
            finish_write: false,
            data: payload.slice(5..10),
        }]))
        .await
        .expect("B must advance to L=10");
        paused.release.send_replace(true);
        assert_eq!(
            rejected
                .await
                .expect("join A")
                .expect_err("A finished short")
                .code(),
            Code::InvalidArgument
        );
        let status = query_status(&mut next, &name)
            .await
            .expect("A must not delete B's prefix");
        assert_eq!(status.committed_size, 10);
        next.write(futures::stream::iter([WriteRequest {
            resource_name: name,
            write_offset: 10,
            finish_write: true,
            data: payload.slice(10..),
        }]))
        .await
        .expect("resume B's prefix");
        assert_readable(&mut next, digest, &payload).await;
        old_handoff.begin();
        old_stop.send(()).expect("stop old");
        old_task.await.expect("join old").expect("drain old");
        handoff.begin();
        stop.send(()).expect("stop");
        task.await.expect("join").expect("drain");
    })
    .await
    .expect("stale rejection deadline");
}

#[tokio::test]
async fn zstd_frame_survives_empty_final_request_in_same_rpc() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let store = Arc::new(MemoryContentStore::new());
        let (channel, handoff, stop, task) =
            handoff_service(store, Arc::new(MemoryUploadSessionStore::default())).await;
        let mut client = ByteStreamClient::new(channel);
        // More than one decoder output buffer also proves empty-input draining still works.
        let payload = Bytes::from(vec![0x42; 3 * gang_cas::STREAM_CHUNK_BYTES + 17]);
        let digest = Digest::from_bytes(&payload);
        let wire = compress_zstd(&payload, DEFAULT_ZSTD_LEVEL).expect("compress");
        let wire_size = i64::try_from(wire.len()).expect("wire size");
        let name = ResourceName::upload("", "empty-final-frame", Compression::Zstd, digest)
            .expect("name")
            .to_string();
        client
            .write(futures::stream::iter([
                WriteRequest {
                    resource_name: name,
                    write_offset: 0,
                    finish_write: false,
                    data: wire.slice(..5),
                },
                WriteRequest {
                    resource_name: String::new(),
                    write_offset: 5,
                    finish_write: false,
                    data: Bytes::new(),
                },
                WriteRequest {
                    resource_name: String::new(),
                    write_offset: 5,
                    finish_write: false,
                    data: wire.slice(5..),
                },
                WriteRequest {
                    resource_name: String::new(),
                    write_offset: wire_size,
                    finish_write: true,
                    data: Bytes::new(),
                },
            ]))
            .await
            .expect("empty final request must preserve the completed frame");
        assert_readable(&mut client, digest, &payload).await;
        handoff.begin();
        stop.send(()).expect("stop");
        task.await.expect("join").expect("drain");
    })
    .await
    .expect("same-RPC finalization deadline");
}

#[tokio::test]
async fn zstd_empty_blob_accepts_empty_finalization() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let store = Arc::new(MemoryContentStore::new());
        let (channel, handoff, stop, task) =
            handoff_service(store, Arc::new(MemoryUploadSessionStore::default())).await;
        let mut client = ByteStreamClient::new(channel);
        for data in [
            Bytes::new(),
            compress_zstd(&[], DEFAULT_ZSTD_LEVEL).expect("empty frame"),
        ] {
            let wire_size = i64::try_from(data.len()).expect("wire size");
            let name =
                ResourceName::upload("", "empty-blob-final", Compression::Zstd, Digest::EMPTY)
                    .expect("name")
                    .to_string();
            let mut requests = Vec::new();
            if !data.is_empty() {
                requests.push(WriteRequest {
                    resource_name: name.clone(),
                    write_offset: 0,
                    finish_write: false,
                    data,
                });
            }
            requests.push(WriteRequest {
                resource_name: name,
                write_offset: wire_size,
                finish_write: true,
                data: Bytes::new(),
            });
            let response = client
                .write(futures::stream::iter(requests))
                .await
                .expect("empty compressed blob finalization")
                .into_inner();
            assert_eq!(response.committed_size, wire_size);
            assert_readable(&mut client, Digest::EMPTY, &[]).await;
        }
        handoff.begin();
        stop.send(()).expect("stop");
        task.await.expect("join").expect("drain");
    })
    .await
    .expect("empty-blob finalization deadline");
}
