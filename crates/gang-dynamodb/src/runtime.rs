//! Pooled connections opened by public traffic cannot lend data-runtime drivers to leases.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use aws_credential_types::Credentials;
use aws_sdk_dynamodb::config::{BehaviorVersion, Region};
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
use tokio::runtime::Handle;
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
    let before = fake.connections();
    let database = database(&fake, control, now)?;
    database.ensure_schema().await?;
    let public = public_listener(Arc::clone(&database), &data, now).await?;
    // Hold public metadata's connection while renewal runs with the data runtime stalled.
    let (arrival, release) = fake.hold_next_request();
    let first = observe(public.address);
    let second = async {
        let public_peer = arrival.await?;
        let peers_before_renewal = fake.connection_peers();
        let before_renewal = fake.connections();
        renew_while_stalled(&database, &data, &lease, now).await?;
        let connections = fake.connections() - before_renewal;
        assert!(
            connections >= 1,
            "expected renewal to open a connection while public traffic was pending, got {connections}"
        );
        let renewal_peer = fake.last_request_peer().ok_or("missing renewal peer")?;
        assert_ne!(renewal_peer, public_peer);
        assert!(!peers_before_renewal.contains(&renewal_peer));
        let _ = release.send(());
        Ok::<(), Box<dyn std::error::Error>>(())
    };
    let (first, second) = tokio::join!(first, second);
    first?;
    second?;
    assert_eq!(
        fake.connections() - before,
        1,
        "public metadata did not reuse its database connection"
    );
    // Let the single-threaded control runtime poll Hyper's connection driver so the socket is
    // back in the idle pool before issuing the single-request lease renewal.
    tokio::task::yield_now().await;
    renew_while_stalled(&database, &data, &lease, now).await?;
    assert_eq!(
        fake.connections() - before,
        1,
        "renewal bypassed the existing pooled connection"
    );
    let _ = public.stop.send(());
    public.serving.await??;
    Ok(())
}

async fn acquire_setup_lease(
    fake: &FakeDynamoDb,
    control: Handle,
    now: Timestamp,
) -> TestResult<gang_spi::Lease> {
    let setup = database(fake, control, now)?;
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

fn database(fake: &FakeDynamoDb, control: Handle, now: Timestamp) -> TestResult<Arc<DynamoDb>> {
    let client = aws_sdk_dynamodb::Client::from_conf(
        aws_sdk_dynamodb::Config::builder()
            .behavior_version(BehaviorVersion::latest())
            .region(Region::new("us-east-1"))
            .credentials_provider(Credentials::new("test", "test", None, None, "runtime-test"))
            .http_client(gang_aws_sdk::http_client_on(control))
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
