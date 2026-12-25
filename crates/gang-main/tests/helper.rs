//! Black-box checks of `gang get`, Bazel's credential helper, against a stored session: the
//! real binary, a real detached `gang __refresh`, and a server that accepts and never answers.

mod support;

use std::error::Error;
use std::fs;
use std::io::Write;
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use support::{required_path, wait_within};

type TestResult = Result<(), Box<dyn Error>>;

/// Deadline for a detached refresh to reach the server and to end.
const LIMIT: Duration = Duration::from_mins(1);
/// The stored token Bazel would cache.
const STORED_TOKEN: &str = "stored-token";
/// The refresh deadline the expiring-token test configures.
const REFRESH_DEADLINE: &str = "2s";
/// Deadline for the helper itself: the refresh deadline plus slack, and far below the ten
/// seconds the server holds the refresher's connection for, so a helper that waited for its
/// refresher would miss it.
const HELPER_LIMIT: Duration = Duration::from_secs(5);

/// A server that accepts one connection and never answers it, and tells the test about it.
struct SilentServer {
    url: String,
    arrivals: Receiver<std::io::Result<TcpStream>>,
}

impl SilentServer {
    fn start() -> Result<Self, Box<dyn Error>> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let url = format!("http://{}/", listener.local_addr()?);
        let (connected, arrivals) = mpsc::channel();
        thread::spawn(move || {
            let held = listener.accept().map(|(stream, _)| stream);
            let _ = connected.send(held);
        });
        Ok(Self { url, arrivals })
    }

    /// Waits for the refresher's connection and closes it, so that the refresh fails and ends.
    fn hang_up(self) -> TestResult {
        let stream = self
            .arrivals
            .recv_timeout(LIMIT)
            .map_err(|_| "no detached refresh reached the server")??;
        drop(stream);
        Ok(())
    }
}

/// The client directory under `home`.
fn client_dir(home: &Path) -> PathBuf {
    home.join(".config").join("gang")
}

/// Stores a workload session against `server` and a bearer token that expires `remaining` from
/// now, in a private client directory. The proof source is a file that exists, so that a refresh
/// gets as far as the server. `options` is the text of `client.toml`.
fn store_login(
    home: &Path,
    server: &str,
    remaining: Duration,
    options: &str,
) -> Result<(), Box<dyn Error>> {
    let client = client_dir(home);
    fs::create_dir_all(&client)?;
    fs::set_permissions(&client, fs::Permissions::from_mode(0o700))?;
    let proof = client.join("proof");
    fs::write(&proof, "workload-proof")?;
    let generation = "[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16]";
    let session = format!(
        r#"{{"generation":{generation},"server":"{server}","ca_pin":null,"provider":"google","kind":{{"kind":"workload","source":{{"kind":"file","path":"{}"}}}}}}"#,
        proof.display()
    );
    let now = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis())?;
    let expires_at = now + u64::try_from(remaining.as_millis())?;
    let token = format!(
        r#"{{"generation":{generation},"token":"{STORED_TOKEN}","issued_at":{},"expires_at":{expires_at}}}"#,
        expires_at - 600_000
    );
    for (name, contents) in [
        ("session.json", session),
        ("token", token),
        ("client.toml", options.to_owned()),
    ] {
        let path = client.join(name);
        fs::write(&path, contents)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

/// Runs `gang get` for `server` with `home` as its home, within `limit`.
fn gang_get(home: &Path, server: &str, limit: Duration) -> Result<Output, Box<dyn Error>> {
    let gang = required_path("GANG_BIN")?;
    let mut child = Command::new(gang)
        .env_clear()
        .env("HOME", home)
        .arg("get")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let request = format!(r#"{{"uri":"{server}cache/blob"}}"#);
    child
        .stdin
        .take()
        .ok_or("the helper has a standard input")?
        .write_all(request.as_bytes())?;
    wait_within(child, limit, true)
}

/// Waits, within [`LIMIT`], for the file the detached refresh leaves when it has ended. There is
/// no event to wait on from outside the process, so the file is looked for at a short interval.
fn wait_for_failure_record(home: &Path) -> TestResult {
    let record = client_dir(home).join("refresh-failure.json");
    let started = Instant::now();
    while !record.exists() {
        if started.elapsed() > LIMIT {
            return Err("the detached refresh left no record of its end".into());
        }
        thread::sleep(Duration::from_millis(20));
    }
    Ok(())
}

/// A stale token is answered at once, and the helper leaves a detached process that renews it:
/// the helper's own pipes close without waiting for that process, which is still talking to the
/// server. Hanging up on it ends it, and it records why.
#[test]
fn stale_token_is_answered_while_a_detached_refresh_contacts_the_server() -> TestResult {
    let dir = tempfile::tempdir()?;
    let server = SilentServer::start()?;
    store_login(dir.path(), &server.url, Duration::from_mins(1), "")?;

    let output = gang_get(dir.path(), &server.url, HELPER_LIMIT)?;

    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let reply: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(
        reply["headers"]["authorization"][0],
        format!("Bearer {STORED_TOKEN}")
    );
    server.hang_up()?;
    wait_for_failure_record(dir.path())
}

/// A token about to expire has the helper start the renewal first and wait for it up to the
/// deadline; past it the helper fails with the typed error while the renewal goes on.
#[test]
fn expiring_token_fails_within_the_deadline_while_the_refresh_goes_on() -> TestResult {
    let dir = tempfile::tempdir()?;
    let server = SilentServer::start()?;
    store_login(
        dir.path(),
        &server.url,
        Duration::from_secs(10),
        &format!("token_refresh_deadline = '{REFRESH_DEADLINE}'\n"),
    )?;

    let started = Instant::now();
    let output = gang_get(dir.path(), &server.url, HELPER_LIMIT)?;
    let elapsed = started.elapsed();

    assert!(!output.status.success(), "the token was not renewed");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains(&format!("was not renewed within {REFRESH_DEADLINE}")),
        "{stderr}"
    );
    assert!(
        stderr.contains("the renewal has been waiting for the server's answer"),
        "the error names what the renewal waits for: {stderr}"
    );
    assert!(
        elapsed >= Duration::from_secs(2),
        "the helper gave up after {elapsed:?}, before its deadline"
    );
    assert!(output.stdout.is_empty(), "no credential is printed");
    server.hang_up()?;
    wait_for_failure_record(dir.path())
}

/// A server that answers every request as a successful `POST /v1/session:authenticate`, with a
/// token of ten minutes, and counts the requests.
struct IssuingServer {
    url: String,
    requests: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    _runtime: tokio::runtime::Runtime,
}

impl IssuingServer {
    fn start() -> Result<Self, Box<dyn Error>> {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        let listener = TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let url = format!("http://{}/", listener.local_addr()?);
        let listener = runtime.block_on(async { tokio::net::TcpListener::from_std(listener) })?;
        let requests = Arc::new(AtomicUsize::new(0));
        let counted = requests.clone();
        let app = axum::Router::new().fallback(move || {
            let counted = counted.clone();
            async move {
                counted.fetch_add(1, Ordering::SeqCst);
                (
                    [(axum::http::header::CONTENT_TYPE, "application/json")],
                    r#"{"token":"issued-token","lifetime":"600s"}"#,
                )
            }
        });
        runtime.spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let app = app.clone();
                tokio::spawn(async move {
                    let _ = hyper_util::server::conn::auto::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .serve_connection(
                        hyper_util::rt::TokioIo::new(stream),
                        hyper_util::service::TowerToHyperService::new(app),
                    )
                    .await;
                });
            }
        });
        Ok(Self {
            url,
            requests,
            _runtime: runtime,
        })
    }

    fn requests(&self) -> usize {
        self.requests.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// A cold or expired token is replaced by the detached refresh, and the helper answers with the
/// token it stored: one exchange, no credential from the old token.
#[test]
fn expiring_token_is_replaced_by_the_detached_refresh_and_answered() -> TestResult {
    let dir = tempfile::tempdir()?;
    let server = IssuingServer::start()?;
    store_login(dir.path(), &server.url, Duration::from_secs(10), "")?;

    let output = gang_get(dir.path(), &server.url, HELPER_LIMIT)?;

    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let reply: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(reply["headers"]["authorization"][0], "Bearer issued-token");
    assert_eq!(server.requests(), 1, "one exchange served the helper");
    Ok(())
}

/// A home with a session and no token at all, as a cold helper finds it.
#[test]
fn cold_home_is_answered_by_the_detached_refresh() -> TestResult {
    let dir = tempfile::tempdir()?;
    let server = IssuingServer::start()?;
    store_login(dir.path(), &server.url, Duration::from_mins(5), "")?;
    fs::remove_file(client_dir(dir.path()).join("token"))?;

    let output = gang_get(dir.path(), &server.url, HELPER_LIMIT)?;

    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let reply: serde_json::Value = serde_json::from_slice(&output.stdout)?;
    assert_eq!(reply["headers"]["authorization"][0], "Bearer issued-token");
    assert_eq!(server.requests(), 1);
    Ok(())
}
