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

/// A [`RefreshStarter`] that starts the renewal as a task and whose wait never ends.
struct Detached(Arc<TestClient>);

impl RefreshStarter for Detached {
    fn start(&self) -> impl Future<Output = ()> {
        drop(renewing(&self.0));
        std::future::pending()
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
    let detached = Detached(client.clone());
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
    harness.clock.advance(Duration::from_secs(1));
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
    let (_front, client) = through_front(&harness, Duration::from_mins(1), Vec::new()).await;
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
    let (_front, client) = through_front(&harness, Duration::from_mins(1), Vec::new()).await;
    let _ = refused_renewals(&harness, &client, 0).await;
    let exchanges_before = exchanges(&harness);
    harness.clock.advance(Duration::from_secs(1));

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
async fn a_cut_connection_is_followed_by_a_renewal_that_works() {
    let harness = Harness::start_plain(ConsoleMode::Silent, google()).await;
    let (front, client) = through_front(&harness, Duration::from_mins(1), vec![Fate::Cut]).await;

    let first = awaiting("the first renewal", client.refresh()).await;
    harness.clock.advance(Duration::from_secs(1));
    let second = awaiting("the second renewal", client.refresh()).await;

    assert!(first.is_err(), "the cut connection ends the first renewal");
    assert_eq!(second.expect("the new connection works"), Refresh::Minted);
    assert_eq!(front.accepted(), 2);
}
