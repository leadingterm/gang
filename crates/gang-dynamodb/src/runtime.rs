//! Pooled connections opened by public traffic cannot lend data-runtime drivers to leases.

use std::future::{self, Future};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::mpsc;
use std::time::Duration;

use aws_credential_types::Credentials;
use aws_sdk_dynamodb::config::{BehaviorVersion, Region};
use aws_smithy_runtime_api::client::http::{
    HttpClient as _, HttpConnector, HttpConnectorFuture, SharedHttpConnector, http_client_fn,
};
use aws_smithy_runtime_api::client::orchestrator::HttpRequest;
use axum::Router;
use axum::http::StatusCode;
use axum::routing::get;
use gang_clock::{TestClock, Timestamp};
use gang_spi::{
    Acquisition, ControllerHostIdentity, ControllerId, LeaderLeasePort, Renewal,
    StateRepositoryPort, Takeover,
};
use gang_testkit::{FakeDynamoDb, TestResult};
use gang_types::{Identity, InstanceId, Principal, ProviderName};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::{Handle, Id};
use tokio::sync::oneshot;

use crate::{DynamoDb, DynamoDbConfig, TableName};

#[test]
fn public_metadata_pool_keeps_lease_renewal_on_control() -> TestResult {
    let control = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    let data = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    let owner = control.handle().clone();
    let result = control.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(15),
            exercise(owner, data.handle().clone()),
        )
        .await?
    });
    data.shutdown_timeout(Duration::from_secs(1));
    control.shutdown_timeout(Duration::from_secs(1));
    result
}

async fn exercise(control: Handle, data: Handle) -> TestResult {
    let fake = FakeDynamoDb::start().await?;
    let now = Timestamp::from_unix_millis(1_800_000_000_000);
    let lease = acquire_setup_lease(&fake, control.clone(), now).await?;
    let control_id = control.id();
    let data_id = data.id();
    let (events, recorded) = mpsc::channel();
    let database = database(&fake, data.clone(), now, events)?;
    let public = public_listener(Arc::clone(&database), &data, now).await?;
    observe(public.address).await?;
    assert_runtime(&recorded, control_id, data_id);
    renew_while_stalled(&database, &data, &lease, now).await?;
    assert_runtime(&recorded, control_id, data_id);
    // Hold public metadata's connection while renewal runs with the data runtime stalled.
    let (arrival, release) = fake.hold_next_request();
    let first = observe(public.address);
    let second = async {
        arrival.await?;
        let result = renew_while_stalled(&database, &data, &lease, now).await;
        let _ = release.send(());
        result
    };
    let (first, second) = tokio::join!(first, second);
    first?;
    second?;
    assert_runtime(&recorded, control_id, data_id);
    let _ = public.stop.send(());
    public.serving.await??;
    Ok(())
}

async fn acquire_setup_lease(
    fake: &FakeDynamoDb,
    control: Handle,
    now: Timestamp,
) -> TestResult<gang_spi::Lease> {
    let (events, _recorded) = mpsc::channel();
    let setup = database(fake, control, now, events)?;
    let candidate = setup
        .register_candidate(
            &ControllerId::new("controller"),
            &ControllerHostIdentity::Persistent(InstanceId::try_new("control-host")?),
        )
        .await?;
    let Acquisition::Acquired(lease) = setup
        .acquire(
            &candidate,
            now,
            now,
            now + Duration::from_secs(10),
            Takeover::Observe,
        )
        .await?
    else {
        return Err("lease was not acquired".into());
    };
    Ok(lease)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Operation {
    Call,
    Poll,
}

#[derive(Debug)]
struct RecordingConnector {
    inner: SharedHttpConnector,
    events: mpsc::Sender<(Operation, Id)>,
}

impl HttpConnector for RecordingConnector {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let _ = self.events.send((Operation::Call, Handle::current().id()));
        let mut response = self.inner.call(request);
        let events = self.events.clone();
        HttpConnectorFuture::new(future::poll_fn(move |context| {
            let _ = events.send((Operation::Poll, Handle::current().id()));
            Pin::new(&mut response).poll(context)
        }))
    }
}

fn assert_runtime(recorded: &mpsc::Receiver<(Operation, Id)>, control: Id, data: Id) {
    let events: Vec<_> = recorded.try_iter().collect();
    assert!(
        events
            .iter()
            .any(|(operation, _)| *operation == Operation::Call),
        "missing connector call"
    );
    assert!(
        events
            .iter()
            .any(|(operation, _)| *operation == Operation::Poll),
        "missing connector poll"
    );
    assert!(
        events.iter().all(|(_, id)| *id == control),
        "unexpected connector runtime: {events:?}"
    );
    assert!(events.iter().all(|(_, id)| *id != data));
}

fn database(
    fake: &FakeDynamoDb,
    control: Handle,
    now: Timestamp,
    events: mpsc::Sender<(Operation, Id)>,
) -> TestResult<Arc<DynamoDb>> {
    let tls = aws_smithy_http_client::tls::TlsContext::builder()
        .with_trust_store(aws_smithy_http_client::tls::TrustStore::empty())
        .build()?;
    let sdk = aws_smithy_http_client::Builder::new()
        .tls_provider(aws_smithy_http_client::tls::Provider::rustls(
            aws_smithy_http_client::tls::rustls_provider::CryptoMode::Ring,
        ))
        .tls_context(tls)
        .build_https();
    let inner = http_client_fn(move |settings, components| {
        SharedHttpConnector::new(RecordingConnector {
            inner: sdk.http_connector(settings, components),
            events: events.clone(),
        })
    });
    let client = aws_sdk_dynamodb::Client::from_conf(
        aws_sdk_dynamodb::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("test", "test", None, None, "runtime-test"))
            .http_client(gang_aws_sdk::http_client_on(control, inner))
            .endpoint_url(fake.endpoint().as_str())
            .build(),
    );
    Ok(Arc::new(DynamoDb::with_client(
        DynamoDbConfig {
            table: TableName::try_new("runtime-test")?,
            region: gang_aws_sdk::Region::try_new("us-east-1")?,
            endpoint: Some(fake.endpoint()),
            client: gang_aws_sdk::ClientSettings::default(),
        },
        client,
        Arc::new(TestClock::new(now)),
    )))
}

struct PublicListener {
    address: SocketAddr,
    stop: oneshot::Sender<()>,
    serving: tokio::task::JoinHandle<std::io::Result<()>>,
}

async fn public_listener(
    database: Arc<DynamoDb>,
    data: &Handle,
    now: Timestamp,
) -> TestResult<PublicListener> {
    let listener = data
        .spawn(async { TcpListener::bind("127.0.0.1:0").await })
        .await??;
    let address = listener.local_addr()?;
    let identity = Arc::new(Identity::new(
        ProviderName::try_new("test")?,
        Principal::try_new("builder")?,
    ));
    let app = Router::new().route(
        "/",
        get(move || {
            let database = Arc::clone(&database);
            let identity = Arc::clone(&identity);
            async move {
                database
                    .observe_principal(&identity, now)
                    .await
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
                Ok::<_, StatusCode>("observed")
            }
        }),
    );
    let (stop, stopped) = oneshot::channel();
    let serving = data.spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async {
                let _ = stopped.await;
            })
            .await
    });
    Ok(PublicListener {
        address,
        stop,
        serving,
    })
}

async fn observe(address: SocketAddr) -> TestResult {
    let mut socket = TcpStream::connect(address).await?;
    socket
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .await?;
    let mut response = Vec::new();
    socket.read_to_end(&mut response).await?;
    assert!(
        response.starts_with(b"HTTP/1.1 200 "),
        "public metadata failed"
    );
    assert!(response.ends_with(b"observed"));
    Ok(())
}

async fn renew_while_stalled(
    database: &DynamoDb,
    data: &Handle,
    lease: &gang_spi::Lease,
    now: Timestamp,
) -> TestResult {
    let (entered, entry) = std::sync::mpsc::sync_channel(1);
    let (release, released) = std::sync::mpsc::sync_channel(1);
    let stalled = data.spawn(async move {
        entered.send(()).expect("stall observer");
        released
            .recv_timeout(Duration::from_secs(5))
            .expect("release data runtime");
    });
    entry.recv_timeout(Duration::from_secs(5))?;
    let expiry = now + Duration::from_secs(20);
    let result =
        tokio::time::timeout(Duration::from_secs(1), database.renew(lease, now, expiry)).await;
    let _ = release.send(());
    stalled.await?;
    let Renewal::Renewed(updated) = result?? else {
        return Err("lease renewal was lost".into());
    };
    assert_eq!(updated.expires_at, expiry);
    assert_eq!(updated.epoch, lease.epoch);
    Ok(())
}
