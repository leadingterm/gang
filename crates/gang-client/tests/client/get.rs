//! The credential helper's reply: the Bazel JSON for the stored session's token, the host check
//! against the session's server, and the request validation.

use std::future::{Future, poll_fn};
use std::path::Path;
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use gang_client::{ClientError, ProofSource, Refresh, WorkloadLogin};
use gang_clock::{Clock, Sleep, TestClock, Tick, Timestamp};
use gang_os::FileLock;
use tempfile::TempDir;

use super::support::*;

async fn login_workload(harness: &Harness, source: &Path) {
    let server = harness.server.url();
    let name = provider("google");
    let _logged_in = harness
        .client()
        .login_workload(WorkloadLogin {
            server: &server,
            provider: &name,
            source: ProofSource::File {
                path: source.to_path_buf(),
            },
            ca_pin: None,
        })
        .await
        .expect("workload login");
}

/// A harness logged in through a workload proof, whose tokens last ten minutes.
async fn logged_in_harness() -> Harness {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    harness.server.set_token_ttl(Duration::from_mins(10));
    harness.server.accept_proof("google", "workload-proof");
    // Beside the client home, in the harness's own directory, so that later mints can read it.
    let source = harness.home.dir().with_file_name("proof");
    std::fs::write(&source, "workload-proof").expect("writing the proof file");
    login_workload(&harness, &source).await;
    harness
}

fn request_for(harness: &Harness, path: &str) -> String {
    let uri = harness
        .server
        .url()
        .join(path)
        .expect("request path joins onto the server url");
    serde_json::json!({ "uri": uri }).to_string()
}

/// Parses a credential reply, so that tests compare its values rather than its key order.
fn parsed(reply: &str) -> serde_json::Value {
    serde_json::from_str(reply).expect("the reply is JSON")
}

/// The instant a reply tells Bazel to ask again.
fn expires(reply: &str) -> Timestamp {
    let text = parsed(reply)["expires"]
        .as_str()
        .expect("the reply has an expiry")
        .to_owned();
    Timestamp::from_rfc3339(&text).expect("the expiry is a timestamp")
}

/// Logs in and moves the clock to `remaining` before the token's expiry. Tokens last ten
/// minutes; the refresh margin is two minutes and the expiry margin thirty seconds.
async fn logged_in_with(remaining: Duration) -> Harness {
    let harness = logged_in_harness().await;
    harness
        .clock
        .advance(Duration::from_mins(10).saturating_sub(remaining));
    harness
}

const STALE: Duration = Duration::from_mins(1);
const EXPIRING: Duration = Duration::from_secs(10);

#[tokio::test]
async fn reply_carries_the_bearer_token_and_when_to_ask_again() {
    let harness = logged_in_harness().await;
    let request = request_for(&harness, "/cache/blob");

    let answer = harness
        .client()
        .get(&request)
        .await
        .expect("the credential reply");

    assert_eq!(
        parsed(&answer.reply),
        serde_json::json!({
            "headers": {"authorization": ["Bearer gang-token-1"]},
            "expires": "2024-01-01T00:08:00Z",
        }),
        "a fresh token is cached until it turns stale, two minutes before its expiry"
    );
    assert!(!answer.refresh_due);
}

#[tokio::test]
async fn unchanged_token_gives_the_same_reply_without_a_new_mint() {
    let harness = logged_in_harness().await;
    let request = request_for(&harness, "/cache/blob");

    let first = harness
        .client()
        .get(&request)
        .await
        .expect("first credential reply");
    let requests_after_first = harness.server.requests().len();
    let second = harness
        .client()
        .get(&request)
        .await
        .expect("second credential reply");

    assert_eq!(first, second);
    assert_eq!(harness.server.token_requests().len(), 1);
    assert_eq!(harness.server.requests().len(), requests_after_first);
}

#[tokio::test]
async fn fresh_bearer_does_not_take_the_client_lock() {
    let harness = logged_in_harness().await;
    let client = harness.client();
    let request = request_for(&harness, "/cache/blob");
    let lock = FileLock::exclusive_blocking(&harness.home.lock_file()).expect("lock is taken");
    let mut get = pin!(client.get(&request));
    let observed = poll_fn(|cx| Poll::Ready(get.as_mut().poll(cx))).await;
    drop(lock);
    assert!(
        matches!(observed, Poll::Ready(Ok(_))),
        "fresh bearer must not wait"
    );
    assert_eq!(harness.server.token_requests().len(), 1);
}

#[tokio::test]
async fn stale_token_is_answered_at_once_without_the_server_or_the_lock() {
    let harness = logged_in_with(STALE).await;
    let client = harness.client();
    let request = request_for(&harness, "/cache/blob");
    let requests_before = harness.server.requests().len();
    // A refresher holds the lock while it mints: the helper must not wait for it.
    let lock = FileLock::exclusive_blocking(&harness.home.lock_file()).expect("lock is taken");
    let mut get = pin!(client.get(&request));

    let observed = poll_fn(|cx| Poll::Ready(get.as_mut().poll(cx))).await;

    drop(lock);
    let Poll::Ready(Ok(answer)) = observed else {
        panic!("a stale token must be answered without waiting, got {observed:?}");
    };
    assert_eq!(
        parsed(&answer.reply)["headers"]["authorization"][0],
        "Bearer gang-token-1"
    );
    assert!(answer.refresh_due, "a stale token asks for its replacement");
    assert_eq!(
        expires(&answer.reply),
        harness.clock.wall() + STALE - Duration::from_secs(30),
        "Bazel asks again where the token enters the expiry margin"
    );
    assert_eq!(harness.server.requests().len(), requests_before);
}

#[tokio::test]
async fn expiring_tokens_wait_for_one_shared_replacement() {
    let harness = logged_in_with(EXPIRING).await;
    let client = harness.client();
    let request = request_for(&harness, "/cache/blob");
    let (entered, release) = harness.server.hold_next_mint();
    let mut mint = pin!(client.get(&request));
    tokio::select! {
        () = entered.notified() => {},
        _ = &mut mint => panic!("replacement completed before the server gate"),
    }
    let mut followers: Vec<_> = (0..8).map(|_| Box::pin(client.get(&request))).collect();
    for follower in &mut followers {
        let polled = poll_fn(|cx| Poll::Ready(follower.as_mut().poll(cx))).await;
        assert!(
            polled.is_pending(),
            "a token inside the expiry margin must wait for its replacement"
        );
    }

    release.notify_one();

    let replaced = mint.await.expect("replacement succeeds");
    assert_eq!(
        parsed(&replaced.reply)["headers"]["authorization"][0],
        "Bearer gang-token-2"
    );
    // Every waiter is polled together: the one that wins the lock holds it until it is polled.
    let mut answers = Vec::new();
    poll_fn(|cx| {
        followers.retain_mut(|follower| match follower.as_mut().poll(cx) {
            Poll::Pending => true,
            Poll::Ready(answer) => {
                answers.push(answer.expect("follower answers"));
                false
            }
        });
        if followers.is_empty() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
    assert_eq!(answers.len(), 8);
    assert!(
        answers.iter().all(|answer| *answer == replaced),
        "waiting callers share the minted bearer"
    );
    assert_eq!(harness.server.token_requests().len(), 2);
}

#[tokio::test]
async fn slow_replacement_of_an_expiring_token_fails_within_the_deadline() {
    let harness = logged_in_with(EXPIRING).await;
    let client = harness.client();
    let request = request_for(&harness, "/cache/blob");
    let stored = std::fs::read(harness.home.token_file()).expect("read stored token");
    let (entered, release) = harness.server.hold_next_mint();
    let deadline = gang_client::ClientOptions::default()
        .token_refresh_deadline
        .get();
    assert!(
        deadline < Duration::from_secs(10),
        "Bazel gives its helper ten seconds"
    );

    let (result, ()) = tokio::join!(client.get(&request), async {
        entered.notified().await;
        harness.clock.advance(deadline);
    });
    // The abandoned request is answered, so that the server can shut down.
    release.notify_one();

    let error = result.expect_err("the server never answers");
    assert!(
        matches!(error, ClientError::TokenRefreshTimedOut { seconds: 5 }),
        "got {error:?}"
    );
    assert!(
        gang_types::Fix::fix(&error).is_some(),
        "the error has a fix"
    );
    assert_eq!(
        std::fs::read(harness.home.token_file()).expect("read stored token"),
        stored,
        "the stored token is untouched"
    );
}

#[tokio::test]
async fn concurrent_refreshes_mint_once() {
    let harness = logged_in_with(STALE).await;
    let client = harness.client();
    let (entered, release) = harness.server.hold_next_mint();
    let mut first = pin!(client.refresh());
    tokio::select! {
        () = entered.notified() => {},
        _ = &mut first => panic!("refresh completed before the server gate"),
    }

    let second = client.refresh().await.expect("second refresh");
    release.notify_one();
    let first = first.await.expect("first refresh");
    let third = client.refresh().await.expect("third refresh");

    assert_eq!(first, Refresh::Minted);
    assert_eq!(second, Refresh::InFlight);
    assert_eq!(third, Refresh::Current);
    assert_eq!(harness.server.token_requests().len(), 2);
}

#[tokio::test]
async fn refresh_leaves_a_fresh_token_alone() {
    let harness = logged_in_harness().await;
    let requests_before = harness.server.requests().len();

    let outcome = harness.client().refresh().await.expect("refresh");

    assert_eq!(outcome, Refresh::Current);
    assert_eq!(harness.server.requests().len(), requests_before);
}

#[tokio::test]
async fn failed_refresh_keeps_the_session_usable_and_records_the_failure() {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    harness.server.set_token_ttl(Duration::from_mins(10));
    harness.server.accept_proof("google", "workload-proof");
    let dir = TempDir::new().expect("proof directory");
    let source = dir.path().join("proof");
    std::fs::write(&source, "workload-proof").expect("write the proof");
    login_workload(&harness, &source).await;
    harness.clock.advance(Duration::from_mins(9));
    let client = harness.client();
    let request = request_for(&harness, "/cache/blob");
    let session = std::fs::read(harness.home.session_file()).expect("read session");
    let token = std::fs::read(harness.home.token_file()).expect("read token");
    std::fs::remove_file(&source).expect("the proof source disappears");

    let failure = client
        .refresh()
        .await
        .expect_err("the proof cannot be read");

    assert_eq!(
        std::fs::read(harness.home.session_file()).expect("read session"),
        session
    );
    assert_eq!(
        std::fs::read(harness.home.token_file()).expect("read token"),
        token
    );
    let recorded = client
        .refresh_failure()
        .expect("read the record")
        .expect("the failure is recorded");
    assert_eq!(recorded.at, harness.clock.wall());
    assert!(
        recorded.error.starts_with(&failure.to_string()),
        "the record names the failure: {}",
        recorded.error
    );
    let answer = client
        .get(&request)
        .await
        .expect("the old token still works");
    assert!(answer.refresh_due);

    std::fs::write(&source, "workload-proof").expect("the proof source returns");
    assert_eq!(client.refresh().await.expect("refresh"), Refresh::Minted);
    assert_eq!(client.refresh_failure().expect("read the record"), None);
}

#[tokio::test]
async fn new_login_forgets_the_failure_of_the_old_one() {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    harness.server.accept_proof("google", "workload-proof");
    let source = harness.home.dir().with_file_name("proof");
    std::fs::write(&source, "workload-proof").expect("write the proof");
    login_workload(&harness, &source).await;
    harness.clock.advance(Duration::from_mins(9));
    std::fs::remove_file(&source).expect("the proof source disappears");
    harness
        .client()
        .refresh()
        .await
        .expect_err("the proof cannot be read");
    assert!(
        harness
            .client()
            .refresh_failure()
            .expect("read the record")
            .is_some()
    );

    std::fs::write(&source, "workload-proof").expect("the proof source returns");
    login_workload(&harness, &source).await;

    assert_eq!(
        harness.client().refresh_failure().expect("read the record"),
        None
    );
}

/// A Bazel server that keeps each reply until its `expires` and whose helper runs the detached
/// refresh to completion before it is asked again never makes the helper wait on the server.
#[tokio::test]
async fn long_lived_bazel_server_never_waits_on_the_server_for_a_token() {
    let harness = logged_in_harness().await;
    let client = harness.client();
    let request = request_for(&harness, "/cache/blob");
    let started = harness.clock.wall();
    let mut asked = 0;

    while harness.clock.wall() < started + Duration::from_hours(1) {
        let requests_before = harness.server.requests().len();
        let answer = client.get(&request).await.expect("credential reply");
        assert_eq!(
            harness.server.requests().len(),
            requests_before,
            "the helper must answer from the stored token"
        );
        asked += 1;
        if answer.refresh_due {
            assert_eq!(
                client.refresh().await.expect("background refresh"),
                Refresh::Minted
            );
        }
        let next = expires(&answer.reply);
        assert!(
            next > harness.clock.wall(),
            "the reply must be worth keeping"
        );
        harness
            .clock
            .advance(next.saturating_duration_since(harness.clock.wall()));
    }

    assert!(asked > 10, "the loop covered several token lifetimes");
    assert!(harness.server.token_requests().len() > 5);
}

#[tokio::test]
async fn get_never_uses_a_bearer_from_another_login_on_the_same_host() {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    harness.server.accept_proof("google", "workload-proof");
    let proof_dir = TempDir::new().expect("proof directory");
    let proof = proof_dir.path().join("proof");
    std::fs::write(&proof, "workload-proof").expect("write fixture proof");
    login_workload(&harness, &proof).await;
    let old_token = std::fs::read(harness.home.token_file()).expect("read old bearer record");
    let request = request_for(&harness, "/cache/blob");
    let client = harness.client();
    let old_reply = client.get(&request).await.expect("first login credential");
    login_workload(&harness, &proof).await;
    std::fs::write(harness.home.token_file(), old_token).expect("simulate mixed generations");

    let reply = client.get(&request).await.expect("new login credential");
    assert!(
        parsed(&reply.reply)["headers"] != parsed(&old_reply.reply)["headers"],
        "must not serve another login's bearer"
    );
    assert_eq!(harness.server.token_requests().len(), 3);
}

#[tokio::test]
async fn request_for_another_host_is_a_host_mismatch() {
    let harness = logged_in_harness().await;
    let request = r#"{"uri":"https://other.example/cache/blob"}"#;

    let error = harness
        .client()
        .get(request)
        .await
        .expect_err("the host differs from the session's server");

    assert!(matches!(error, ClientError::HostMismatch { .. }));
    assert_eq!(harness.server.token_requests().len(), 1);
}

#[tokio::test]
async fn get_checks_the_host_against_the_session_it_mints_for() {
    let first = logged_in_harness().await;
    let second = logged_in_harness().await;
    first.clock.advance(Duration::from_mins(10));
    let request = request_for(&first, "/cache/blob");
    let client = first.client();
    let lock = FileLock::exclusive_blocking(&first.home.lock_file()).expect("lock is taken");
    let mut get = pin!(client.get(&request));
    let polled = poll_fn(|cx| Poll::Ready(get.as_mut().poll(cx))).await;
    assert!(polled.is_pending(), "get must wait for the client lock");

    let mut session: serde_json::Value = serde_json::from_slice(
        &std::fs::read(second.home.session_file()).expect("read second session"),
    )
    .expect("second session is JSON");
    let server = second
        .server
        .url()
        .as_str()
        .replace("127.0.0.1", "localhost");
    session["server"] = server.into();
    std::fs::write(
        first.home.session_file(),
        serde_json::to_vec(&session).expect("encode second session"),
    )
    .expect("store second session");
    std::fs::copy(second.home.token_file(), first.home.token_file())
        .expect("store second bearer token");
    drop(lock);

    assert!(matches!(
        get.await,
        Err(ClientError::HostMismatch { requested, server })
            if requested == "127.0.0.1" && server == "localhost"
    ));
}

#[tokio::test]
async fn malformed_request_json_is_a_credential_request_error() {
    let harness = logged_in_harness().await;

    let error = harness
        .client()
        .get("uri=https://cache.example.com/")
        .await
        .expect_err("the request is not JSON");

    assert!(matches!(error, ClientError::CredentialRequest(_)));
}

#[tokio::test]
async fn reply_without_a_session_is_not_logged_in() {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    let request = request_for(&harness, "/cache/blob");

    let error = harness
        .client()
        .get(&request)
        .await
        .expect_err("no session is stored");

    assert!(matches!(error, ClientError::NotLoggedIn));
}

struct RetryClock {
    clock: Arc<TestClock>,
    sleeping: tokio::sync::Notify,
}

impl Clock for RetryClock {
    fn wall(&self) -> Timestamp {
        self.clock.wall()
    }
    fn monotonic(&self) -> Tick {
        self.clock.monotonic()
    }
    fn sleep_until(&self, deadline: Tick) -> Sleep {
        if deadline.saturating_duration_since(self.clock.monotonic()) == Duration::from_millis(100)
        {
            self.sleeping.notify_one();
        }
        self.clock.sleep_until(deadline)
    }
}

#[tokio::test]
async fn get_mints_after_marked_refusal_for_missing_or_expired_token() {
    for missing in [true, false] {
        let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
        harness.server.accept_proof("google", "workload-proof");
        let dir = TempDir::new().expect("proof directory");
        let source = dir.path().join("proof");
        std::fs::write(&source, "workload-proof").expect("proof file");
        login_workload(&harness, &source).await;
        if missing {
            std::fs::remove_file(harness.home.token_file()).expect("remove cached token");
        } else {
            harness.clock.advance(Duration::from_mins(10));
        }
        let before = harness.server.requests().len();
        harness.server.script_responses(&[(
            503,
            &[("gang-request-not-started", "true")],
            b"warming",
        )]);
        let clock = Arc::new(RetryClock {
            clock: harness.clock.clone(),
            sleeping: tokio::sync::Notify::new(),
        });
        let client = gang_client::Client::new(
            harness.home.clone(),
            gang_client::ClientOptions::default(),
            harness.providers.clone(),
            harness.console().clone(),
            clock.clone(),
        );
        let request = request_for(&harness, "/cache/blob");
        let (result, ()) = tokio::join!(client.get(&request), async {
            clock.sleeping.notified().await;
            clock.clock.advance(Duration::from_millis(100));
        });
        assert!(result.is_ok());
        let requests = harness.server.requests();
        assert_eq!(requests.len(), before + 2);
        assert_eq!(requests[before], requests[before + 1]);
    }
}
