//! Black-box checks of `gang get`, Bazel's credential helper, against a stored session.

mod support;

use std::error::Error;
use std::fs;
use std::io::Write;
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use support::{required_path, wait_within};

type TestResult = Result<(), Box<dyn Error>>;

/// Deadline for the detached refresh to reach the server.
const LIMIT: Duration = Duration::from_mins(1);
/// Deadline for the helper itself: far below the ten seconds the server connection is held for,
/// so a helper that waited for its refresh would miss it.
const HELPER_LIMIT: Duration = Duration::from_secs(5);
/// The credential Bazel would cache, as the stored token is worded.
const STORED_TOKEN: &str = "stored-token";
/// How long before its expiry a token is stale, by default: inside two minutes, outside thirty seconds.
const STALE_REMAINING: Duration = Duration::from_mins(1);

/// A client directory holding a workload session against `server` and a bearer token that
/// expires `remaining` from now. The token's proof source is a file that exists, so that a
/// refresh gets as far as the server.
fn store_login(home: &Path, server: &str, remaining: Duration) -> Result<(), Box<dyn Error>> {
    let client = home.join(".config").join("gang");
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
    for (name, contents) in [("session.json", session), ("token", token)] {
        let path = client.join(name);
        fs::write(&path, contents)?;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600))?;
    }
    Ok(())
}

/// A stale token is answered at once, and the helper leaves a detached process that renews it:
/// the helper's own pipes close without waiting for that process, which is still talking to the
/// server.
#[test]
fn stale_token_is_answered_while_a_detached_refresh_contacts_the_server() -> TestResult {
    let dir = tempfile::tempdir()?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let server = format!("http://{}/", listener.local_addr()?);
    store_login(dir.path(), &server, STALE_REMAINING)?;
    let (connected, arrivals) = mpsc::channel();
    thread::spawn(move || {
        // The server never answers: the refresh stays in flight while the helper is checked.
        let held = listener.accept();
        let _ = connected.send(held);
        thread::park();
    });

    let gang = required_path("GANG_BIN")?;
    let mut child = Command::new(gang)
        .env_clear()
        .env("HOME", dir.path())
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
    let output = wait_within(child, HELPER_LIMIT, true)?;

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
    let refresher = arrivals
        .recv_timeout(LIMIT)
        .map_err(|_| "no detached refresh reached the server")?;
    refresher?;
    Ok(())
}
