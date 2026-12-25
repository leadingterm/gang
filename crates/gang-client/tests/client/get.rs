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
/// minutes; the refresh margin is five minutes and the expiry margin thirty seconds.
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
    let starts = Starts::default();

    let reply = harness
        .client()
        .get(&request, &starts)
        .await
        .expect("the credential reply");

    assert_eq!(
        parsed(&reply),
        serde_json::json!({
            "headers": {"authorization": ["Bearer gang-token-1"]},
            "expires": "2024-01-01T00:05:00Z",
        }),
        "a fresh token is cached until it turns stale, at half of its life"
    );
    assert_eq!(starts.count(), 0, "a fresh token needs no replacement");
}

#[tokio::test]
async fn unchanged_token_gives_the_same_reply_without_a_new_mint() {
    let harness = logged_in_harness().await;
    let request = request_for(&harness, "/cache/blob");
    let starts = Starts::default();

    let first = harness
        .client()
        .get(&request, &starts)
        .await
        .expect("first credential reply");
    let requests_after_first = harness.server.requests().len();
    let second = harness
        .client()
        .get(&request, &starts)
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
    let starts = Starts::default();
    let lock = FileLock::exclusive_blocking(&harness.home.lock_file()).expect("lock is taken");
    let mut get = pin!(client.get(&request, &starts));
    let observed = poll_fn(|cx| Poll::Ready(get.as_mut().poll(cx))).await;
    drop(lock);
    assert!(
        matches!(observed, Poll::Ready(Ok(_))),
        "fresh bearer must not wait"
    );
    assert_eq!(harness.server.token_requests().len(), 1);
}

#[tokio::test]
async fn stale_token_is_answered_at_once_and_starts_one_replacement() {
    let harness = logged_in_with(STALE).await;
    let client = harness.client();
    let request = request_for(&harness, "/cache/blob");
    let starts = Starts::default();
    let requests_before = harness.server.requests().len();
    // A refresher holds the lock while it mints: the helper must not wait for it.
    let lock = FileLock::exclusive_blocking(&harness.home.lock_file()).expect("lock is taken");
    let mut get = pin!(client.get(&request, &starts));

    let observed = poll_fn(|cx| Poll::Ready(get.as_mut().poll(cx))).await;

    drop(lock);
    let Poll::Ready(Ok(reply)) = observed else {
        panic!("a stale token must be answered without waiting, got {observed:?}");
    };
    assert_eq!(
        parsed(&reply)["headers"]["authorization"][0],
        "Bearer gang-token-1"
    );
    assert_eq!(
        starts.count(),
        1,
        "a stale token has its replacement started"
    );
    assert_eq!(
        expires(&reply),
        harness.clock.wall() + STALE - Duration::from_secs(30),
        "Bazel asks again where the token enters the expiry margin"
    );
    assert_eq!(harness.server.requests().len(), requests_before);
}

#[tokio::test]
async fn expiring_tokens_share_one_exchange_and_are_answered_with_its_token() {
    let harness = logged_in_with(EXPIRING).await;
    let (client, time) = harness.observed_client();
    let request = request_for(&harness, "/cache/blob");
    let starter = InProcessRefresh::through(&client);

    // The callers that find the renewal lock taken try it again after each retry delay.
    let retry = gang_client::ClientOptions::default()
        .api_retry_initial_backoff
        .get();
    let replies = time
        .passing(
            retry,
            join_all((0..8).map(|_| client.get(&request, &starter)).collect()),
        )
        .await;

    assert_eq!(starter.count(), 8, "every caller starts a replacement");
    for reply in replies {
        let reply = reply.expect("every caller is answered");
        assert_eq!(
            parsed(&reply)["headers"]["authorization"][0],
            "Bearer gang-token-2",
            "waiting callers share the minted bearer"
        );
    }
    assert_eq!(
        harness.server.token_requests().len(),
        2,
        "one login and one exchange"
    );
}

#[tokio::test]
async fn slow_replacement_of_an_expiring_token_stops_the_wait_and_not_the_exchange() {
    let harness = logged_in_with(EXPIRING).await;
    let client = harness.client();
    let request = request_for(&harness, "/cache/blob");
    let stored = std::fs::read(harness.home.token_file()).expect("read stored token");
    let hung = HungRefresh::default();
    let deadline = gang_client::ClientOptions::default()
        .token_refresh_deadline
        .get();
    assert!(
        deadline < Duration::from_secs(10),
        "Bazel gives its helper ten seconds"
    );
    let mut get = pin!(client.get(&request, &hung));
    let early = poll_fn(|cx| Poll::Ready(get.as_mut().poll(cx))).await;
    assert!(early.is_pending(), "the replacement has not ended");

    harness
        .clock
        .advance(deadline.saturating_sub(Duration::from_millis(1)));
    let almost = poll_fn(|cx| Poll::Ready(get.as_mut().poll(cx))).await;
    assert!(almost.is_pending(), "the deadline has not passed");
    harness.clock.advance(Duration::from_millis(1));
    let error = get.await.expect_err("the replacement never ends");

    assert!(
        matches!(error, ClientError::TokenRefreshTimedOut { deadline: d, .. } if d == deadline),
        "got {error:?}"
    );
    assert!(
        gang_types::Fix::fix(&error).is_some(),
        "the error has a fix"
    );
    assert_eq!(hung.count(), 1, "the replacement was started first");
    assert_eq!(
        std::fs::read(harness.home.token_file()).expect("read stored token"),
        stored,
        "the stored token is untouched"
    );
}

/// What `gang get` reports for an expiring token whose exchange fails with `status`, and what the
/// exchange reports when a caller runs it itself.
async fn refusal_reports(
    status: u16,
    body: &[u8],
) -> ((String, Vec<String>, Option<String>), ClientError) {
    let exchange = logged_in_with(EXPIRING).await;
    exchange.server.force_response(status, body.to_vec());
    let expected = exchange
        .client()
        .token()
        .await
        .expect_err("the exchange is refused");

    let helper = logged_in_with(EXPIRING).await;
    helper.server.force_response(status, body.to_vec());
    let client = helper.client();
    let error = client
        .get(
            &credential_request(&helper),
            &InProcessRefresh::through(&client),
        )
        .await
        .expect_err("the refresh is refused");
    (report_of(&expected), error)
}

#[tokio::test]
async fn a_refused_exchange_is_reported_with_the_servers_status_and_the_same_fix() {
    let (expected, error) = refusal_reports(403, br#"{"message":"principal revoked"}"#).await;

    assert!(
        matches!(error, ClientError::TokenRefreshFailed(_)),
        "got {error:?}"
    );
    assert_eq!(report_of(&error), expected);
    assert!(
        expected.0.starts_with("the server answered 403"),
        "{}",
        expected.0
    );
    assert_eq!(
        expected.2.as_deref(),
        Some("ask an operator for a role that grants the permission the action needs")
    );
}

#[tokio::test]
async fn a_rate_limited_exchange_is_reported_as_rate_limited() {
    let (expected, error) = refusal_reports(429, b"slow down").await;

    assert_eq!(report_of(&error), expected);
    assert_eq!(expected.0, "the server is rate limiting this client");
}

/// An expiring login whose server nobody answers for, and the credential request for it.
async fn with_dead_server(port: u16) -> (Harness, String) {
    let harness = logged_in_with(EXPIRING).await;
    let server = format!("http://127.0.0.1:{port}/");
    let session = std::fs::read_to_string(harness.home.session_file()).expect("read session");
    let moved = session.replace(harness.server.url().as_str(), &server);
    std::fs::write(harness.home.session_file(), moved).expect("write session");
    (harness, format!(r#"{{"uri":"{server}cache/blob"}}"#))
}

#[tokio::test]
async fn an_unreachable_server_is_reported_with_the_reach_fix() {
    let port = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a port");
        listener.local_addr().expect("the bound address").port()
    };
    let (exchange, _) = with_dead_server(port).await;
    let expected = exchange
        .client()
        .token()
        .await
        .expect_err("nothing answers");
    let (helper, request) = with_dead_server(port).await;
    let client = helper.client();

    // The renewal dials again until the time its token leaves is spent, as time passes. The
    // helper gives up long before, and says what the renewal does.
    let waiting = Arc::new(helper.client());
    let helper_error = with_time_passing(
        &helper.clock,
        client.get(&request, &SpawnedRefresh::through(&waiting)),
    )
    .await
    .expect_err("the renewal has not ended when the helper gives up");
    let ClientError::TokenRefreshTimedOut { stalled, .. } = &helper_error else {
        panic!("got {helper_error:?}");
    };
    let stalled = stalled.as_ref().expect("the renewal says what it does");
    assert_eq!(stalled.doing, "connecting to the server");
    assert!(
        stalled
            .last_failure
            .as_deref()
            .is_some_and(|failure| failure.to_lowercase().contains("refused")),
        "the last attempt's failure is named: {stalled}"
    );
    assert!(
        stalled.to_string().contains("; the last attempt failed: "),
        "{stalled}"
    );

    let error = with_time_passing(&helper.clock, client.refresh())
        .await
        .expect_err("nothing answers");

    assert_eq!(report_of(&error), report_of(&expected));
    assert!(report_of(&error).2.is_some(), "the failure names a fix");
}

#[tokio::test]
async fn expiring_token_for_another_host_starts_nothing() {
    let harness = logged_in_with(EXPIRING).await;
    let starts = Starts::default();

    let error = harness
        .client()
        .get(r#"{"uri":"https://other.example/cache/blob"}"#, &starts)
        .await
        .expect_err("the host differs from the session's server");

    assert!(matches!(error, ClientError::HostMismatch { .. }));
    assert_eq!(starts.count(), 0);
}

#[tokio::test]
async fn a_refresh_that_meets_a_running_one_leaves_the_exchange_to_it() {
    let harness = logged_in_with(STALE).await;
    let client = harness.client();
    let (entered, release) = harness.server.hold_next_mint();
    let mut first = pin!(client.refresh());
    tokio::select! {
        () = entered.notified() => {},
        _ = &mut first => panic!("refresh completed before the server gate"),
    }
    let second = client.refresh();
    release.notify_one();

    let outcomes = join_all(vec![
        Box::pin(first) as std::pin::Pin<Box<dyn Future<Output = _>>>,
        Box::pin(second),
    ])
    .await;
    let third = client.refresh().await.expect("third refresh");

    let outcomes: Vec<_> = outcomes
        .into_iter()
        .map(|outcome| outcome.expect("refresh"))
        .collect();
    assert_eq!(
        outcomes,
        [Refresh::Minted, Refresh::Running],
        "the token is still usable, so the second refresh has nothing to wait for"
    );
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

/// A workload login whose proof the test can take away, and a clock nine minutes on.
async fn nine_minutes_in() -> (Harness, std::path::PathBuf) {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    harness.server.set_token_ttl(Duration::from_mins(10));
    harness.server.accept_proof("google", "workload-proof");
    let source = harness.home.dir().with_file_name("proof");
    std::fs::write(&source, "workload-proof").expect("write the proof");
    login_workload(&harness, &source).await;
    harness.clock.advance(Duration::from_mins(9));
    (harness, source)
}

#[tokio::test]
async fn failed_refresh_keeps_the_session_usable_and_records_the_failure() {
    let (harness, source) = nine_minutes_in().await;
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
    let recorded = harness
        .home
        .refresh_failure()
        .expect("read the record")
        .expect("the failure is recorded");
    assert_eq!(recorded.at, harness.clock.wall());
    assert_eq!(
        report_of(&ClientError::TokenRefreshFailed(recorded.failure)),
        report_of(&failure),
        "the record reports the failure as the refresh did"
    );
    let starts = Starts::default();
    let reply = client
        .get(&request, &starts)
        .await
        .expect("the old token still works");
    assert_eq!(
        parsed(&reply)["headers"]["authorization"][0],
        "Bearer gang-token-1"
    );
    assert_eq!(starts.count(), 1);

    std::fs::write(&source, "workload-proof").expect("the proof source returns");
    assert_eq!(client.refresh().await.expect("refresh"), Refresh::Minted);
    assert_eq!(
        harness.home.refresh_failure().expect("read the record"),
        None
    );
}

#[tokio::test]
async fn a_failure_of_an_earlier_login_is_not_reported_for_the_new_one() {
    let (harness, source) = nine_minutes_in().await;
    std::fs::remove_file(&source).expect("the proof source disappears");
    harness
        .client()
        .refresh()
        .await
        .expect_err("the proof cannot be read");
    assert!(
        harness
            .home
            .refresh_failure()
            .expect("read the record")
            .is_some()
    );

    std::fs::write(&source, "workload-proof").expect("the proof source returns");
    login_workload(&harness, &source).await;

    assert_eq!(
        harness.home.refresh_failure().expect("read the record"),
        None
    );
}

/// A Bazel server that keeps each reply until its `expires`, and whose helper's replacements run
/// to completion before it is asked again, never has the helper wait on the server.
#[tokio::test]
async fn long_lived_bazel_server_never_waits_on_the_server_for_a_token() {
    let harness = logged_in_harness().await;
    let client = harness.client();
    let request = request_for(&harness, "/cache/blob");
    let started = harness.clock.wall();
    let mut asked = 0;

    while harness.clock.wall() < started + Duration::from_hours(1) {
        let requests_before = harness.server.requests().len();
        let starts = Starts::default();
        let reply = client
            .get(&request, &starts)
            .await
            .expect("credential reply");
        assert_eq!(
            harness.server.requests().len(),
            requests_before,
            "the helper must answer from the stored token"
        );
        asked += 1;
        if starts.count() > 0 {
            assert_eq!(
                client.refresh().await.expect("background refresh"),
                Refresh::Minted
            );
        }
        let next = expires(&reply);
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
    let old_reply = client
        .get(&request, &Starts::default())
        .await
        .expect("first login credential");
    login_workload(&harness, &proof).await;
    std::fs::write(harness.home.token_file(), old_token).expect("simulate mixed generations");

    let reply = client
        .get(&request, &InProcessRefresh::through(&client))
        .await
        .expect("new login credential");
    assert!(
        parsed(&reply)["headers"] != parsed(&old_reply)["headers"],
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
        .get(request, &Starts::default())
        .await
        .expect_err("the host differs from the session's server");

    assert!(matches!(error, ClientError::HostMismatch { .. }));
    assert_eq!(harness.server.token_requests().len(), 1);
}

#[tokio::test]
async fn malformed_request_json_is_a_credential_request_error() {
    let harness = logged_in_harness().await;

    let error = harness
        .client()
        .get("uri=https://cache.example.com/", &Starts::default())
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
        .get(&request, &Starts::default())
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
        let starter = InProcessRefresh::through(&client);
        let (result, ()) = tokio::join!(client.get(&request, &starter), async {
            clock.sleeping.notified().await;
            clock.clock.advance(Duration::from_millis(100));
        });
        assert!(result.is_ok());
        let requests = harness.server.requests();
        assert_eq!(requests.len(), before + 2);
        assert_eq!(requests[before], requests[before + 1]);
    }
}
