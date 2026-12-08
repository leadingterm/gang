//! Stateless cache frontend authentication, protocol serving and graceful shutdown.

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use gang_authn::{Token, TokenConfig, TokenKey, TokenUse};
use gang_clock::{Clock, SystemClock};
use gang_config::ServerConfig;
use gang_engine::EngineConfig;
use gang_reapi::build::bazel::remote::execution::v2::action_cache_client::ActionCacheClient;
use gang_reapi::build::bazel::remote::execution::v2::capabilities_client::CapabilitiesClient;
use gang_reapi::build::bazel::remote::execution::v2::content_addressable_storage_client::ContentAddressableStorageClient;
use gang_reapi::build::bazel::remote::execution::v2::execution_client::ExecutionClient;
use gang_reapi::build::bazel::remote::execution::v2::{
    Action, ActionResult, BatchReadBlobsRequest, BatchUpdateBlobsRequest, Command, ExecuteRequest,
    FindMissingBlobsRequest, GetActionResultRequest, GetCapabilitiesRequest,
    UpdateActionResultRequest, batch_update_blobs_request,
};
use gang_reapi::google::bytestream::byte_stream_client::ByteStreamClient;
use gang_reapi::google::bytestream::{ReadRequest, WriteRequest};
use gang_reapi::google::longrunning::GetOperationRequest;
use gang_reapi::google::longrunning::operations_client::OperationsClient;
use gang_server::CacheProxy;
use gang_spi::{
    BlobStream, ByteRange, CertificateSignerPort, ContentStore, ControllerReady, ControllerStores,
    Plugin, PluginContext, PortError,
};
use gang_testkit::{MemoryActionStore, MemoryContentStore, TestResult, TestSigner};
use gang_types::{Digest, Identity, Principal, ProviderName, Url};
use parking_lot::Mutex;
use prost::Message as _;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, oneshot};
use tonic::transport::Endpoint;

#[derive(Debug, Default)]
struct HeldStore {
    inner: MemoryContentStore,
    next: Mutex<Option<oneshot::Receiver<()>>>,
    entered: Notify,
}

impl ContentStore for HeldStore {
    async fn find_missing(
        &self,
        digests: &[Digest],
        missing: &mut Vec<Digest>,
    ) -> Result<(), PortError> {
        let held = self.next.lock().take();
        if let Some(held) = held {
            self.entered.notify_one();
            let _ = held.await;
        }
        self.inner.find_missing(digests, missing).await
    }
    async fn read(
        &self,
        digest: Digest,
        range: ByteRange,
    ) -> Result<Option<BlobStream>, PortError> {
        self.inner.read(digest, range).await
    }
    async fn write(&self, digest: Digest, body: BlobStream) -> Result<(), PortError> {
        self.inner.write(digest, body).await
    }

    fn usage(&self) -> Option<gang_spi::EngineStore> {
        self.inner.usage()
    }
}

fn authorized<T>(message: T, token: &str) -> TestResult<tonic::Request<T>> {
    let mut request = tonic::Request::new(message);
    request
        .metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse()?);
    Ok(request)
}

async fn health(address: std::net::SocketAddr, path: &str) -> TestResult<http::StatusCode> {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let mut socket = TcpStream::connect(address).await?;
    socket
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await?;
    let mut response = Vec::new();
    socket.read_to_end(&mut response).await?;
    let text = std::str::from_utf8(&response)?;
    Ok(http::StatusCode::from_bytes(
        text.split_whitespace()
            .nth(1)
            .ok_or("HTTP status missing")?
            .as_bytes(),
    )?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cache_proxy_authenticates_serves_and_drains_without_controller_state() -> TestResult {
    tokio::time::timeout(Duration::from_secs(20), async {
        let config: ServerConfig = toml::from_str("transport = 'plaintext'\nrole = 'cache_proxy'")?;
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let health_listener = TcpListener::bind("127.0.0.1:0").await?;
        let health_address = health_listener.local_addr()?;
        let endpoint: Url = format!("http://{address}").parse()?;
        let clock = Arc::new(SystemClock::new());
        let signer = TestSigner::authority()?;
        let key = TokenKey::from_spki(&signer.public_key().await?)?;
        let identity = Identity::new(
            ProviderName::try_new("test")?,
            Principal::try_new("builder")?,
        );
        let token = gang_authn::mint(
            &signer,
            &key,
            &gang_authn::issuer_of(&endpoint),
            &identity,
            clock.wall(),
            Duration::from_mins(1),
            TokenUse::Client,
        )
        .await?;
        let token_config: TokenConfig = toml::from_str("providers = ['test']")?;
        let clients = Token::build(
            token_config,
            &PluginContext {
                config_path: Path::new("gang.toml"),
            },
        )?;
        let proxy = CacheProxy::prepare(
            listener,
            endpoint,
            signer,
            clock,
            clients,
            config,
            tokio::runtime::Handle::current(),
        )
        .await?
        .with_health(Some(health_listener));
        let api = proxy.api();
        let store = Arc::new(HeldStore::default());
        let stores = ControllerStores {
            content: Arc::clone(&store),
            actions: Arc::new(MemoryActionStore::new()),
            uploads: Arc::new(gang_testkit::MemoryUploadSessionStore::default()),
        };
        let (stop, stopped) = oneshot::channel();
        let (ready, readiness) = ControllerReady::channel();
        let serving = tokio::spawn(proxy.run(
            move |listening| {
                gang_engine::serve_cache(EngineConfig::default(), stores, listening, api, ready)
            },
            async move {
                let _ = stopped.await;
            },
        ));
        readiness.await?;
        assert_eq!(health(address, "/health").await?, http::StatusCode::OK);
        assert_eq!(
            health(health_address, "/ready").await?,
            http::StatusCode::OK
        );
        let channel = Endpoint::from_shared(format!("http://{address}"))?
            .connect()
            .await?;
        let token = token.token.expose();
        assert_cache_proxy_capabilities(channel.clone(), token).await?;
        let missing = assert_cache_proxy_cas_and_ac(channel.clone(), token).await?;
        assert_cache_proxy_rejects_execution(channel.clone(), token).await?;

        let mut cas = ContentAddressableStorageClient::new(channel);
        let (release, held) = oneshot::channel();
        *store.next.lock() = Some(held);
        let request = authorized(missing, token)?;
        let running = tokio::spawn(async move { cas.find_missing_blobs(request).await });
        store.entered.notified().await;
        let _ = stop.send(());
        // The separate control listener remains live after admission stops and before RPC drain.
        loop {
            if health(health_address, "/ready").await? == http::StatusCode::SERVICE_UNAVAILABLE {
                break;
            }
        }
        assert!(!serving.is_finished(), "shutdown dropped an admitted RPC");
        let _ = release.send(());
        assert!(running.await??.into_inner().missing_blob_digests.is_empty());
        serving.await??;
        Ok::<(), Box<dyn std::error::Error>>(())
    })
    .await?
}

async fn assert_cache_proxy_capabilities(
    channel: tonic::transport::Channel,
    token: &str,
) -> TestResult {
    let mut capabilities = CapabilitiesClient::new(channel);
    assert_eq!(
        capabilities
            .get_capabilities(GetCapabilitiesRequest::default())
            .await
            .err()
            .ok_or("anonymous client")?
            .code(),
        tonic::Code::Unauthenticated
    );
    assert_eq!(
        capabilities
            .get_capabilities(authorized(GetCapabilitiesRequest::default(), "invalid")?)
            .await
            .err()
            .ok_or("invalid token")?
            .code(),
        tonic::Code::Unauthenticated
    );
    let response = capabilities
        .get_capabilities(authorized(GetCapabilitiesRequest::default(), token)?)
        .await?
        .into_inner();
    assert!(response.execution_capabilities.is_none());
    assert!(response.cache_capabilities.is_some());
    Ok(())
}

async fn assert_cache_proxy_cas_and_ac(
    channel: tonic::transport::Channel,
    token: &str,
) -> Result<FindMissingBlobsRequest, Box<dyn std::error::Error>> {
    let mut cas = ContentAddressableStorageClient::new(channel.clone());
    let payload = Bytes::from_static(b"stateless cache contents");
    let digest = gang_reapi::to_proto(&Digest::from_bytes(&payload))?;
    let missing = FindMissingBlobsRequest {
        blob_digests: vec![digest.clone()],
        ..Default::default()
    };
    assert_eq!(
        cas.find_missing_blobs(authorized(missing.clone(), token)?)
            .await?
            .into_inner()
            .missing_blob_digests,
        vec![digest.clone()]
    );
    let updates = cas
        .batch_update_blobs(authorized(
            BatchUpdateBlobsRequest {
                requests: vec![batch_update_blobs_request::Request {
                    digest: Some(digest.clone()),
                    data: payload.clone(),
                    compressor: 0,
                }],
                ..Default::default()
            },
            token,
        )?)
        .await?
        .into_inner();
    assert_eq!(
        updates.responses[0]
            .status
            .as_ref()
            .ok_or("batch status")?
            .code,
        0
    );
    let read = cas
        .batch_read_blobs(authorized(
            BatchReadBlobsRequest {
                digests: vec![digest.clone()],
                ..Default::default()
            },
            token,
        )?)
        .await?
        .into_inner();
    assert_eq!(read.responses[0].data, payload);
    assert_cache_proxy_bytestream(channel.clone(), &digest, &payload, token).await?;
    assert_cache_proxy_ac(channel, &mut cas, token).await?;
    Ok(missing)
}

async fn assert_cache_proxy_ac(
    channel: tonic::transport::Channel,
    cas: &mut ContentAddressableStorageClient<tonic::transport::Channel>,
    token: &str,
) -> TestResult {
    // Every action is pinned, so the public cache proxy refuses client ActionCache writes and
    // serves authenticated reads.
    let command = Command::default().encode_to_vec();
    let command_digest = gang_reapi::to_proto(&Digest::from_bytes(&command))?;
    let action = Action {
        command_digest: Some(command_digest.clone()),
        platform: Some(gang_reapi::build::bazel::remote::execution::v2::Platform {
            properties: vec![
                gang_reapi::build::bazel::remote::execution::v2::platform::Property {
                    name: gang_types::property::ACTION_ENVIRONMENT.to_owned(),
                    value: "host:test".to_owned(),
                },
            ],
        }),
        ..Default::default()
    }
    .encode_to_vec();
    let action_digest = gang_reapi::to_proto(&Digest::from_bytes(&action))?;
    cas.batch_update_blobs(authorized(
        BatchUpdateBlobsRequest {
            requests: [(command_digest, command), (action_digest.clone(), action)]
                .into_iter()
                .map(|(digest, data)| batch_update_blobs_request::Request {
                    digest: Some(digest),
                    data: data.into(),
                    compressor: 0,
                })
                .collect(),
            ..Default::default()
        },
        token,
    )?)
    .await?;
    let mut ac = ActionCacheClient::new(channel);
    let denied = ac
        .update_action_result(authorized(
            UpdateActionResultRequest {
                action_digest: Some(action_digest.clone()),
                action_result: Some(ActionResult {
                    exit_code: 19,
                    ..Default::default()
                }),
                ..Default::default()
            },
            token,
        )?)
        .await
        .err()
        .ok_or("clients cannot write results for pinned actions")?;
    assert_eq!(denied.code(), tonic::Code::PermissionDenied);
    let miss = ac
        .get_action_result(authorized(
            GetActionResultRequest {
                action_digest: Some(action_digest),
                ..Default::default()
            },
            token,
        )?)
        .await
        .err()
        .ok_or("unwritten action result is absent")?;
    assert_eq!(miss.code(), tonic::Code::NotFound);
    Ok(())
}

async fn assert_cache_proxy_bytestream(
    channel: tonic::transport::Channel,
    digest: &gang_reapi::build::bazel::remote::execution::v2::Digest,
    payload: &Bytes,
    token: &str,
) -> TestResult {
    let mut bs = ByteStreamClient::new(channel);
    let resource = format!(
        "uploads/roundtrip/blobs/{}/{}",
        digest.hash, digest.size_bytes
    );
    let written = bs
        .write(authorized(
            futures::stream::iter([WriteRequest {
                resource_name: resource,
                write_offset: 0,
                finish_write: true,
                data: payload.clone(),
            }]),
            token,
        )?)
        .await?
        .into_inner();
    assert_eq!(written.committed_size, digest.size_bytes);
    let mut read = bs
        .read(authorized(
            ReadRequest {
                resource_name: format!("blobs/{}/{}", digest.hash, digest.size_bytes),
                read_offset: 0,
                read_limit: 0,
            },
            token,
        )?)
        .await?
        .into_inner();
    let mut bytes = Vec::new();
    while let Some(frame) = read.message().await? {
        bytes.extend_from_slice(&frame.data);
    }
    assert_eq!(bytes, *payload);
    Ok(())
}

async fn assert_cache_proxy_rejects_execution(
    channel: tonic::transport::Channel,
    token: &str,
) -> TestResult {
    assert_eq!(
        ExecutionClient::new(channel.clone())
            .execute(authorized(ExecuteRequest::default(), token)?)
            .await
            .err()
            .ok_or("cache-only execution")?
            .code(),
        tonic::Code::Unimplemented
    );
    assert_eq!(
        OperationsClient::new(channel)
            .get_operation(authorized(GetOperationRequest::default(), token)?)
            .await
            .err()
            .ok_or("cache-only operations")?
            .code(),
        tonic::Code::Unimplemented
    );
    Ok(())
}
