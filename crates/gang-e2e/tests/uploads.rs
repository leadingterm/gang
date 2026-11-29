//! `ByteStream` staging capacity through the real filesystem backend and gRPC service.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use gang_clock::{TestClock, Timestamp};
use gang_engine::{ByteStreamService, InflightBlobBudget};
use gang_local::FilesystemUploadSessionStore;
use gang_reapi::google::bytestream::byte_stream_client::ByteStreamClient;
use gang_reapi::google::bytestream::{QueryWriteStatusRequest, WriteRequest};
use gang_spi::{UPLOAD_SESSION_TTL, UploadSessionStore};
use gang_testkit::{MemoryContentStore, TestResult};
use gang_types::{Digest, NonZeroBytes};
use tonic::Code;
use tonic::transport::server::TcpIncoming;
use tonic::transport::{Channel, Server};

async fn abandon(
    client: &mut ByteStreamClient<Channel>,
    name: String,
    data: Bytes,
) -> Result<(), tonic::Status> {
    client
        .write(futures::stream::iter([WriteRequest {
            resource_name: name,
            write_offset: 0,
            finish_write: false,
            data,
        }]))
        .await?;
    Ok(())
}

#[tokio::test]
async fn sequential_abandoned_rpcs_hit_staging_budget_and_recover() -> TestResult {
    tokio::time::timeout(Duration::from_secs(10), async {
        let root = tempfile::TempDir::new()?;
        let clock = Arc::new(TestClock::new(Timestamp::UNIX_EPOCH));
        let allocation_unit = rustix::fs::statvfs(root.path())?.f_frsize.max(1);
        let budget = allocation_unit * 32;
        let prefix_size = usize::try_from(allocation_unit * 4)?;
        let sessions = Arc::new(FilesystemUploadSessionStore::new(
            root.path().to_owned(),
            clock.clone(),
            budget,
        )?);
        let service = ByteStreamService::with_defaults(
            Arc::new(MemoryContentStore::new()),
            Arc::clone(&sessions),
            InflightBlobBudget::new(NonZeroBytes::mib(1)),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(
            Server::builder()
                .add_service(service.into_server())
                .serve_with_incoming_shutdown(TcpIncoming::from(listener), async {
                    let _ = stopped.await;
                }),
        );
        let mut client = ByteStreamClient::new(
            Channel::from_shared(format!("http://{address}"))?
                .connect()
                .await?,
        );
        let payload = Bytes::from(vec![0x42; prefix_size + 3]);
        let digest = Digest::from_bytes(&payload);
        let name = |id: &str| format!("uploads/{id}/blobs/{}/{}", digest.hex(), digest.size());
        let first = name("abandoned-0");
        abandon(&mut client, first.clone(), payload.slice(..prefix_size)).await?;
        let mut exhausted = false;
        // Even without metadata overhead, eight prefixes consume the entire byte budget.
        for index in 1..=8 {
            match abandon(
                &mut client,
                name(&format!("abandoned-{index}")),
                payload.slice(..prefix_size),
            )
            .await
            {
                Ok(()) => {}
                Err(error) => {
                    assert_eq!(error.code(), Code::ResourceExhausted);
                    exhausted = true;
                    break;
                }
            }
        }
        assert!(exhausted, "fresh UUIDs must share one staging budget");
        let status = client
            .query_write_status(QueryWriteStatusRequest {
                resource_name: first.clone(),
            })
            .await?
            .into_inner();
        assert_eq!(
            status.committed_size,
            i64::try_from(prefix_size)?,
            "pressure must preserve existing prefixes"
        );
        sessions
            .remove(Digest::from_bytes(first.as_bytes()))
            .await?;
        abandon(
            &mut client,
            name("after-cleanup"),
            payload.slice(..prefix_size),
        )
        .await?;
        clock.advance(UPLOAD_SESSION_TTL);
        abandon(
            &mut client,
            name("after-expiry"),
            payload.slice(..prefix_size),
        )
        .await?;
        stop.send(()).map_err(|()| "server stopped early")?;
        server.await??;
        Ok(())
    })
    .await?
}
