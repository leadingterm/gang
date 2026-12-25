//! The background renewal on a bad link: a token is renewed at half of its life, with the time
//! its stale zone leaves, a connection that does not come up is begun again, the one exchange
//! that is waited for is shared, and a caller that gives up says what the renewal is stuck on.
//!
//! A front in front of the fake server stands for the link: it holds a connection for a time on
//! the test clock, never answers it, or cuts it.

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;
use std::time::Duration;

use gang_client::{Client, ClientError, ProofSource, Refresh, RefreshStarter, WorkloadLogin};
use gang_clock::{Clock, Sleep, TestClock};
use gang_types::Url;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use super::support::*;

type TestClient = Client<FakeProviders, FakeConsole, Arc<TestClock>>;

/// What a front does with the connections it accepts, by their order of arrival.
#[derive(Clone, Copy)]
enum Fate {
    /// Passes the connection to the server at once.
    Pass,
    /// Passes it after `Duration` of the test clock.
    Hold(Duration),
    /// Accepts it and never reads or writes.
    Silent,
    /// Closes it at once.
    Cut,
}

/// A TCP front of the fake server. Every connection after the scripted ones is passed.
struct Front {
    url: Url,
    accepted: Arc<AtomicUsize>,
    arrived: Arc<Notify>,
}

impl Front {
    async fn start(server: &Url, clock: Arc<TestClock>, fates: Vec<Fate>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("binding the front");
        let port = listener.local_addr().expect("the front's address").port();
        let target = format!(
            "127.0.0.1:{}",
            server.port_or_known_default().expect("the server's port")
        );
        let accepted = Arc::new(AtomicUsize::new(0));
        let arrived = Arc::new(Notify::new());
        let (count, notify) = (accepted.clone(), arrived.clone());
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accepting at the front");
                let fate = fates
                    .get(count.fetch_add(1, Ordering::SeqCst))
                    .copied()
                    .unwrap_or(Fate::Pass);
                // The hold ends a time after the connection arrived, not after its task ran.
                let hold = match fate {
                    Fate::Hold(time) => Some(clock.sleep(time)),
                    _ => None,
                };
                notify.notify_waiters();
                tokio::spawn(serve(stream, fate, hold, target.clone()));
            }
        });
        let own_port = server.port_or_known_default().expect("the server's port");
        let url = server
            .as_str()
            .replacen(&format!(":{own_port}"), &format!(":{port}"), 1);
        Self {
            url: Url::parse(&url).expect("the front's url"),
            accepted,
            arrived,
        }
    }

    /// Waits until `count` connections have arrived.
    async fn arrivals(&self, count: usize) {
        awaiting(&format!("{count} connections at the front"), async {
            loop {
                let arrival = self.arrived.notified();
                if self.accepted.load(Ordering::SeqCst) >= count {
                    return;
                }
                arrival.await;
            }
        })
        .await;
    }

    fn accepted(&self) -> usize {
        self.accepted.load(Ordering::SeqCst)
    }
}

async fn serve(mut stream: TcpStream, fate: Fate, hold: Option<Sleep>, target: String) {
    match fate {
        Fate::Cut => return,
        Fate::Silent => std::future::pending::<()>().await,
        Fate::Hold(_) | Fate::Pass => {}
    }
    if let Some(hold) = hold {
        hold.await;
    }
    let Ok(mut server) = TcpStream::connect(target).await else {
        return;
    };
    let _ = copy_bidirectional(&mut stream, &mut server).await;
}

/// Logs in through a workload proof, pinned to the fixture CA when the server speaks TLS, and
/// returns the harness with the clock `remaining` before the token's expiry. The session then
/// names `front`'s address.
async fn through_front(
    harness: &Harness,
    remaining: Duration,
    fates: Vec<Fate>,
) -> (Front, Arc<TestClient>) {
    harness.server.accept_proof("google", "workload-proof");
    let source = harness.home.dir().with_file_name("proof");
    std::fs::write(&source, "workload-proof").expect("writing the proof file");
    let server = harness.server.url();
    let pin = ca_pin();
    let name = provider("google");
    let _logged_in = harness
        .client()
        .login_workload(WorkloadLogin {
            server: &server,
            provider: &name,
            source: ProofSource::File { path: source },
            ca_pin: (server.scheme() == "https").then_some(&pin),
        })
        .await
        .expect("workload login");
    harness
        .clock
        .advance(Duration::from_mins(10).saturating_sub(remaining));
    let front = Front::start(&server, harness.clock.clone(), fates).await;
    let path = harness.home.session_file();
    let session = std::fs::read_to_string(&path).expect("reading the session");
    std::fs::write(&path, session.replace(server.as_str(), front.url.as_str()))
        .expect("pointing the session at the front");
    (front, Arc::new(harness.client()))
}

fn request_for(front: &Front) -> String {
    let uri = front.url.join("/cache/blob").expect("the path joins");
    serde_json::json!({ "uri": uri }).to_string()
}

fn bearer(reply: &str) -> String {
    let value: serde_json::Value = serde_json::from_str(reply).expect("the reply is JSON");
    value["headers"]["authorization"][0]
        .as_str()
        .expect("the reply carries a bearer")
        .to_owned()
}

/// Starts the renewal as a task of its own, as `gang get` starts `gang __refresh`.
fn renewing(client: &Arc<TestClient>) -> JoinHandle<Result<Refresh, ClientError>> {
    let client = client.clone();
    tokio::spawn(async move { client.refresh().await })
}

/// Waits for `awaited`, which the test clock cannot drive (real I/O, or a task that waits for
/// it), for at most half a minute of real time: a test that waits for something that never
/// comes fails, naming it, instead of hanging.
async fn awaiting<F: Future>(what: &str, awaited: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(30), awaited)
        .await
        .unwrap_or_else(|_| panic!("still waiting for {what} after 30 s"))
}

/// Lets tasks that can run without the clock run.
async fn settle() {
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
}

/// A [`RefreshStarter`] that only counts.
#[derive(Default)]
struct Counting(AtomicUsize);

impl RefreshStarter for Counting {
    fn start(&self) -> impl Future<Output = ()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        std::future::ready(())
    }
}

#[tokio::test]
async fn a_tls_handshake_that_takes_twenty_seconds_is_waited_for_and_gang_get_never_waits() {
    let harness = Harness::start_tls(ConsoleMode::Silent, google()).await;
    let (front, client) = through_front(
        &harness,
        Duration::from_mins(5),
        vec![Fate::Hold(Duration::from_secs(20))],
    )
    .await;
    let renewal = renewing(&client);
    front.arrivals(1).await;

    let counting = Counting::default();
    let request = request_for(&front);
    let mut get = pin!(client.get(&request, &counting));
    let Poll::Ready(Ok(reply)) = poll_fn(|cx| Poll::Ready(get.as_mut().poll(cx))).await else {
        panic!("a stale token is answered at once, while the renewal is stuck in its handshake");
    };
    assert_eq!(bearer(&reply), "Bearer gang-token-1");
    for _ in 0..2 {
        harness.clock.advance(Duration::from_secs(10));
        settle().await;
    }
    let renewed = awaiting("the renewal to end", renewal)
        .await
        .expect("the renewal task ends");

    assert_eq!(
        renewed.expect("the renewal waited for the handshake"),
        Refresh::Minted
    );
    assert_eq!(
        harness.server.token_requests().len(),
        2,
        "login and renewal"
    );
}

#[tokio::test]
async fn a_connection_nobody_answers_is_begun_again_at_half_of_the_time_left() {
    let harness = Harness::start_tls(ConsoleMode::Silent, google()).await;
    // Four and a half minutes of servable life are left: the renewal may take 270 s.
    let (front, client) = through_front(&harness, Duration::from_mins(5), vec![Fate::Silent]).await;
    let renewal = renewing(&client);
    front.arrivals(1).await;

    let counting = Counting::default();
    let reply = client
        .get(&request_for(&front), &counting)
        .await
        .expect("a stale token is answered at once");
    assert_eq!(bearer(&reply), "Bearer gang-token-1");
    harness.clock.advance(Duration::from_secs(134));
    settle().await;
    assert_eq!(front.accepted(), 1, "not begun again before half of 270 s");
    harness.clock.advance(Duration::from_secs(1));
    front.arrivals(2).await;
    let renewed = awaiting("the renewal to end", renewal)
        .await
        .expect("the renewal task ends");

    assert_eq!(
        renewed.expect("the second connection came up"),
        Refresh::Minted
    );
    assert_eq!(
        harness.server.token_requests().len(),
        2,
        "login and renewal"
    );
}

#[tokio::test]
async fn a_token_is_served_until_its_last_seconds_while_the_renewal_waits_for_an_answer() {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    let (front, client) = through_front(&harness, Duration::from_mins(5), Vec::new()).await;
    let (entered, release) = harness.server.hold_next_mint();
    let renewal = renewing(&client);
    awaiting("the exchange to reach the server", entered.notified()).await;
    let counting = Counting::default();

    // Five minutes, one minute and thirty-one seconds are left: the expiry margin is thirty.
    for (step, left) in [
        (Duration::ZERO, Duration::from_mins(5)),
        (Duration::from_mins(4), Duration::from_mins(1)),
        (Duration::from_secs(29), Duration::from_secs(31)),
    ] {
        harness.clock.advance(step);
        let reply = client
            .get(&request_for(&front), &counting)
            .await
            .unwrap_or_else(|error| panic!("with {left:?} left the old token is served: {error}"));
        assert_eq!(bearer(&reply), "Bearer gang-token-1", "with {left:?} left");
    }
    release.notify_one();
    assert_eq!(
        awaiting("the renewal to end", renewal)
            .await
            .expect("the renewal task ends")
            .expect("the answer came"),
        Refresh::Minted
    );
}

#[tokio::test]
async fn the_error_names_what_the_renewal_is_waiting_for() {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    let (front, client) = through_front(&harness, Duration::from_secs(20), Vec::new()).await;
    let (entered, release) = harness.server.hold_next_mint();
    let deadline = gang_client::ClientOptions::default()
        .token_refresh_deadline
        .get();
    let request = request_for(&front);
    let detached = SpawnedRefresh::through(&client);
    let mut get = pin!(client.get(&request, &detached));
    assert!(
        poll_fn(|cx| Poll::Ready(get.as_mut().poll(cx)))
            .await
            .is_pending(),
        "an expiring token waits for its renewal"
    );
    awaiting("the exchange to reach the server", entered.notified()).await;

    harness.clock.advance(deadline);
    let error = awaiting("the helper to give up", get)
        .await
        .expect_err("the renewal never answers");

    let ClientError::TokenRefreshTimedOut { stalled, .. } = &error else {
        panic!("got {error:?}");
    };
    let stalled = stalled.as_ref().expect("the renewal says what it does");
    assert_eq!(stalled.doing, "waiting for the server's answer");
    assert_eq!(stalled.for_how_long, deadline);
    assert_eq!(stalled.last_failure, None, "no attempt has failed yet");
    assert_eq!(
        error.to_string(),
        "the bearer token was not renewed within 8s"
    );
    assert_eq!(
        gang_types::error_chain(&error).causes(),
        ["the renewal has been waiting for the server's answer for 8s".to_owned()]
    );
    release.notify_one();
    settle().await;
}

/// How many token exchanges the server has received, answered or not.
fn exchanges(harness: &Harness) -> usize {
    harness
        .server
        .requests()
        .iter()
        .filter(|(_, path, _, _)| path.ends_with(":authenticate"))
        .count()
}

/// Starts a renewal against a server that refuses, holding the first one's request at the
/// server until the others queue behind it, then lets the refusal go.
async fn refused_renewals(
    harness: &Harness,
    client: &Arc<TestClient>,
    followers: usize,
) -> Vec<String> {
    let (entered, release) = harness.server.hold_next_mint();
    harness
        .server
        .force_response(403, br#"{"message":"principal revoked"}"#.to_vec());
    let leader = renewing(client);
    awaiting("the exchange to reach the server", entered.notified()).await;
    let queued: Vec<_> = (0..followers).map(|_| renewing(client)).collect();
    settle().await;
    release.notify_one();
    let mut reports = Vec::new();
    for renewal in std::iter::once(leader).chain(queued) {
        let error = awaiting("the renewal to end", renewal)
            .await
            .expect("the renewal task ends")
            .expect_err("the server refuses");
        reports.push(report_of(&error).0);
    }
    reports
}

#[tokio::test]
async fn renewals_queued_behind_a_refused_exchange_share_its_failure() {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    let (_front, client) = through_front(&harness, Duration::from_secs(20), Vec::new()).await;
    let exchanges_before = exchanges(&harness);

    let reports = refused_renewals(&harness, &client, 3).await;

    assert_eq!(
        exchanges(&harness) - exchanges_before,
        1,
        "one exchange served the four renewals"
    );
    assert!(
        reports
            .iter()
            .all(|report| report.starts_with("the server answered 403")),
        "{reports:?}"
    );
}

#[tokio::test]
async fn a_renewal_that_begins_after_a_failure_tries_again() {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    let (_front, client) = through_front(&harness, Duration::from_secs(20), Vec::new()).await;
    let _ = refused_renewals(&harness, &client, 0).await;
    let exchanges_before = exchanges(&harness);

    let error = awaiting("the later renewal", client.refresh())
        .await
        .expect_err("the server still refuses");

    assert!(
        matches!(error, ClientError::Server { status: 403, .. }),
        "the refusal is the server's own, not a shared one: {error:?}"
    );
    assert_eq!(
        exchanges(&harness) - exchanges_before,
        1,
        "a later renewal makes its own exchange"
    );
}

#[tokio::test]
async fn a_cut_connection_is_dialed_again_within_seconds() {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    let (front, client) = through_front(&harness, Duration::from_mins(1), vec![Fate::Cut]).await;

    let renewal = renewing(&client);
    // The retry waits a tenth of a second, then dials: time moves until the second connection.
    awaiting("a second connection", async {
        while front.accepted() < 2 {
            settle().await;
            harness.clock.advance(Duration::from_millis(100));
        }
    })
    .await;
    let renewed = awaiting("the renewal to end", renewal)
        .await
        .expect("the renewal task ends");

    assert_eq!(renewed.expect("the new connection works"), Refresh::Minted);
    assert_eq!(front.accepted(), 2);
}

#[tokio::test]
async fn a_request_that_is_not_answered_is_asked_again_and_the_login_survives() {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    let (front, client) = through_front(&harness, Duration::from_mins(5), Vec::new()).await;
    harness.server.share_grants();
    harness.server.lose_next_answer();
    let exchanges_before = exchanges(&harness);
    let renewal = renewing(&client);
    awaiting("the first request to be processed", async {
        while exchanges(&harness) == exchanges_before {
            settle().await;
        }
    })
    .await;

    harness
        .clock
        .advance(gang_client::ClientOptions::default().http_timeout.get());
    let renewed = awaiting("the renewal to end", renewal)
        .await
        .expect("the renewal task ends")
        .expect("the second request was answered");

    assert_eq!(renewed, Refresh::Minted);
    assert!(
        std::fs::read_to_string(harness.home.token_file())
            .expect("the token")
            .contains("gang-token-2"),
        "the grant of the first request, whose answer was lost, is the one stored"
    );
    let requests = harness.server.requests();
    let sent: Vec<_> = requests
        .iter()
        .filter(|(_, path, _, _)| path.ends_with(":authenticate"))
        .collect();
    assert_eq!(sent.len() - exchanges_before, 2, "asked again once");
    assert_eq!(
        sent[sent.len() - 2],
        sent[sent.len() - 1],
        "the same request"
    );
    assert_eq!(front.accepted(), 2, "on a new connection");
    assert!(
        harness.home.session_file().exists(),
        "the login is still stored"
    );
}

/// The two locks of a renewal held by a test as a holder that never ends, with the record it
/// would keep: the identity files are not locked, the renewal lock is.
struct StuckRenewal {
    _lock: gang_os::FileLock,
}

fn stuck_renewal(harness: &Harness, doing: &str) -> StuckRenewal {
    let session: serde_json::Value = serde_json::from_slice(
        &std::fs::read(harness.home.session_file()).expect("reading the session"),
    )
    .expect("the session is JSON");
    let record = serde_json::json!({
        "state": "renewing",
        "generation": session["generation"],
        "since": harness.clock.wall(),
        "doing": doing,
    });
    std::fs::write(harness.home.renewal_file(), record.to_string()).expect("writing the record");
    let lock = gang_os::FileLock::exclusive_blocking(&harness.home.dir().join("renewal-lock"))
        .expect("the renewal lock is taken");
    StuckRenewal { _lock: lock }
}

#[tokio::test]
async fn a_login_during_a_renewal_does_not_wait_for_it_and_wins() {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    let (_front, client) = through_front(&harness, Duration::from_mins(5), Vec::new()).await;
    let (entered, release) = harness.server.hold_next_mint();
    let renewal = renewing(&client);
    awaiting("the request to reach the server", entered.notified()).await;
    let source = harness.home.dir().with_file_name("proof");
    let server = harness.server.url();
    let name = provider("google");

    let logged_in = awaiting(
        "the login, which must not wait for the renewal",
        harness.client().login_workload(WorkloadLogin {
            server: &server,
            provider: &name,
            source: ProofSource::File { path: source },
            ca_pin: None,
        }),
    )
    .await
    .expect("the login completes while the renewal waits for its answer");
    let stored = std::fs::read(harness.home.token_file()).expect("the login's token");
    release.notify_one();
    let renewed = awaiting("the renewal to end", renewal)
        .await
        .expect("the renewal task ends")
        .expect("the renewal ends without an error");

    assert_eq!(logged_in.provider, name);
    assert_eq!(
        renewed,
        Refresh::Current,
        "the renewal's result was dropped"
    );
    assert_eq!(
        std::fs::read(harness.home.token_file()).expect("the token"),
        stored,
        "the login's token stands"
    );
}

#[tokio::test]
async fn reading_the_stored_login_during_a_renewal_answers_at_once() {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    let (_front, client) = through_front(&harness, Duration::from_mins(5), Vec::new()).await;
    let (entered, release) = harness.server.hold_next_mint();
    let renewal = renewing(&client);
    awaiting("the request to reach the server", entered.notified()).await;

    let login = awaiting(
        "the stored login, which must not wait for the renewal",
        gang_client::stored_login(&harness.home),
    )
    .await
    .expect("the stored login is read");
    let provider = awaiting(
        "the stored provider, which must not wait for the renewal",
        harness.client().stored_provider(),
    )
    .await
    .expect("the stored provider is read");

    assert!(login.is_some());
    assert_eq!(provider, Some(super::support::provider("google")));
    release.notify_one();
    drop(awaiting("the renewal to end", renewal).await);
}

#[tokio::test]
async fn a_renewal_whose_holder_died_is_taken_over_and_never_reported() {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    let (front, client) = through_front(&harness, Duration::from_secs(20), Vec::new()).await;
    let (entered, _release) = harness.server.hold_next_mint();
    let renewal = renewing(&client);
    awaiting("the request to reach the server", entered.notified()).await;
    renewal.abort();
    drop(renewal.await);
    settle().await;
    let record = std::fs::read_to_string(harness.home.renewal_file()).expect("the record stays");
    assert!(
        record.contains("renewing"),
        "the dead holder's record: {record}"
    );
    let deadline = gang_client::ClientOptions::default()
        .token_refresh_deadline
        .get();
    let request = request_for(&front);
    let hung = HungRefresh::default();
    let mut get = pin!(client.get(&request, &hung));
    assert!(
        poll_fn(|cx| Poll::Ready(get.as_mut().poll(cx)))
            .await
            .is_pending()
    );

    harness.clock.advance(deadline);
    let error = awaiting("the helper to give up", get)
        .await
        .expect_err("nothing renews");
    let taken_over = awaiting("the next renewal", client.refresh())
        .await
        .expect("the next renewal takes over");

    let ClientError::TokenRefreshTimedOut { stalled, .. } = &error else {
        panic!("got {error:?}");
    };
    assert_eq!(
        *stalled, None,
        "no exchange holds the lock: nothing to report"
    );
    assert_eq!(taken_over, Refresh::Minted);
}

#[tokio::test]
async fn a_caller_waits_for_the_renewal_lock_within_the_budget_and_says_what_it_waits_for() {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    let (_front, client) = through_front(&harness, Duration::ZERO, Vec::new()).await;
    let _holder = stuck_renewal(&harness, "connecting to the server");
    let budget = gang_client::ClientOptions::default().api_retry_budget.get();
    let mut token = pin!(client.token());
    assert!(
        poll_fn(|cx| Poll::Ready(token.as_mut().poll(cx)))
            .await
            .is_pending(),
        "the token has expired and a renewal holds the lock"
    );

    harness.clock.advance(budget);
    let error = awaiting("the caller to give up", token)
        .await
        .expect_err("the lock is never released");

    let ClientError::TokenRefreshTimedOut { deadline, stalled } = &error else {
        panic!("got {error:?}");
    };
    assert_eq!(*deadline, budget);
    assert_eq!(
        stalled.as_ref().map(|stalled| stalled.doing.as_str()),
        Some("connecting to the server")
    );
}

#[tokio::test]
async fn a_background_renewal_of_a_usable_token_ends_at_once_when_another_holds_the_lock() {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    let (_front, client) = through_front(&harness, Duration::from_mins(1), Vec::new()).await;
    let _holder = stuck_renewal(&harness, "connecting to the server");
    let mut refresh = pin!(client.refresh());

    let observed = poll_fn(|cx| Poll::Ready(refresh.as_mut().poll(cx))).await;

    assert!(
        matches!(observed, Poll::Ready(Ok(Refresh::Running))),
        "got {observed:?}"
    );
}

/// A clock whose wall reading the test can set, as a laptop's is by sleep or by the network
/// time, while the monotonic reading goes on as it does.
struct SetClock {
    inner: Arc<TestClock>,
    offset_millis: std::sync::atomic::AtomicI64,
}

impl SetClock {
    fn set_wall(&self, by_millis: i64) {
        self.offset_millis.store(by_millis, Ordering::SeqCst);
    }
}

impl Clock for SetClock {
    fn wall(&self) -> gang_clock::Timestamp {
        let offset = self.offset_millis.load(Ordering::SeqCst);
        let now = self.inner.wall().as_unix_millis();
        gang_clock::Timestamp::from_unix_millis(now.saturating_add_signed(offset))
    }

    fn monotonic(&self) -> gang_clock::Tick {
        self.inner.monotonic()
    }

    fn sleep_until(&self, deadline: gang_clock::Tick) -> gang_clock::Sleep {
        self.inner.sleep_until(deadline)
    }
}

type SetClient = Client<FakeProviders, FakeConsole, Arc<SetClock>>;

fn client_on(harness: &Harness) -> (Arc<SetClient>, Arc<SetClock>) {
    let clock = Arc::new(SetClock {
        inner: harness.clock.clone(),
        offset_millis: std::sync::atomic::AtomicI64::new(0),
    });
    let client = Client::new(
        harness.home.clone(),
        gang_client::ClientOptions::default(),
        harness.providers.clone(),
        harness.console().clone(),
        clock.clone(),
    );
    (Arc::new(client), clock)
}

#[tokio::test]
async fn a_machine_that_sleeps_in_the_middle_of_a_renewal_gives_up_when_the_token_is_gone() {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    let (_front, _) = through_front(&harness, Duration::from_mins(5), Vec::new()).await;
    let (client, clock) = client_on(&harness);
    let (entered, _release) = harness.server.hold_next_mint();
    let renewal = {
        let client = client.clone();
        tokio::spawn(async move { client.refresh().await })
    };
    awaiting("the request to reach the server", entered.notified()).await;

    // An hour passes on the wall clock and not on the monotonic one: the token ended long ago.
    clock.set_wall(3_600_000);
    harness
        .clock
        .advance(gang_client::ClientOptions::default().http_timeout.get());
    let ended = awaiting("the renewal to end", renewal)
        .await
        .expect("the renewal task ends");

    assert!(
        ended.is_err(),
        "nothing is left of the time the token could be served, so the unanswered request is not asked again: {ended:?}"
    );
}

#[tokio::test]
async fn a_wall_clock_set_back_after_a_failure_does_not_make_renewals_refuse() {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    let (_front, plain) = through_front(&harness, Duration::from_secs(20), Vec::new()).await;
    let _ = refused_renewals(&harness, &plain, 0).await;
    let (client, clock) = client_on(&harness);
    clock.set_wall(-5_000);
    let exchanges_before = exchanges(&harness);

    let error = awaiting("the later renewal", client.refresh())
        .await
        .expect_err("the server still refuses");

    assert!(
        matches!(error, ClientError::Server { status: 403, .. }),
        "{error:?}"
    );
    assert_eq!(
        exchanges(&harness) - exchanges_before,
        1,
        "the renewal made its own exchange"
    );
}
