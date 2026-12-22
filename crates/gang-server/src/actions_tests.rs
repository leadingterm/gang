use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use crate::actions::{ActionsCache, ActionsRefresher, Settling};
use crate::builds::BuildsCell;
use crate::leadership::Leading;
use gang_clock::{Clock, TestClock, Timestamp};
use gang_config::BuildsConfig;
use gang_spi::{ActionInfo, ActionsView, BuildWaiting, ListingLimits, QueuedActionView};
use gang_state::Counting;
use gang_testkit::FakeScheduler;
use gang_types::{BuildId, FleetSet, NonZeroDuration};

use crate::test_support::start_clock;

const REFRESH: NonZeroDuration = NonZeroDuration::from_secs(1);
const INTERVAL: Duration = REFRESH.get();
const LIMITS: ListingLimits = ListingLimits {
    running: 10,
    queued: 10,
};

fn queued(op: &str) -> QueuedActionView {
    QueuedActionView {
        pending_reason: None,
        info: ActionInfo {
            op: op.to_owned(),
            digest: format!("{op}/1"),
            target: "//pkg:target".to_owned(),
            mnemonic: "Javac".to_owned(),
            priority: 0,
            build: None,
            reservation: gang_types::ActionResources::default(),
            learned_reservation: None,
        },
        queued_since: Timestamp::UNIX_EPOCH,
        candidates: FleetSet::EMPTY,
        refusal: None,
    }
}

/// A refresher whose controller has led since the start and needs no time to settle.
fn refresher_of<'a>(
    scheduler: &'a FakeScheduler,
    clock: &'a Arc<TestClock>,
    cache: &ActionsCache,
) -> ActionsRefresher<'a, FakeScheduler, Arc<TestClock>> {
    let leading = Leading::default();
    leading.set(clock.wall());
    settling_refresher(
        scheduler,
        clock,
        cache,
        settling(&leading, Duration::ZERO, Duration::ZERO),
        BuildsCell::new(&BuildsConfig::default()),
    )
}

fn settling(leading: &Leading, period: Duration, client_return: Duration) -> Settling {
    Settling {
        leading: leading.clone(),
        period,
        client_return,
    }
}

/// The counting of a settled controller's sample taken at `at`, whose clients have `back` to
/// return.
fn standing_at(at: Timestamp, back: Duration) -> Counting {
    Counting::Standing {
        idle_before: Some(Timestamp::from_unix_millis(
            at.as_unix_millis() - u64::try_from(back.as_millis()).expect("small"),
        )),
    }
}

fn settling_refresher<'a>(
    scheduler: &'a FakeScheduler,
    clock: &'a Arc<TestClock>,
    cache: &ActionsCache,
    settling: Settling,
    builds: BuildsCell,
) -> ActionsRefresher<'a, FakeScheduler, Arc<TestClock>> {
    ActionsRefresher::new(
        scheduler,
        clock,
        cache.clone(),
        LIMITS,
        REFRESH,
        settling,
        builds,
    )
}

fn counting(cache: &ActionsCache) -> Option<Counting> {
    cache.read(|sample| sample.map(|sample| sample.counting))
}

/// A view holding the queued actions `ops`.
fn view_of(ops: &[&str]) -> ActionsView {
    ActionsView {
        queued: ops.iter().copied().map(queued).collect(),
        ..ActionsView::default()
    }
}

/// The sample time and content the cache holds, or `None` before the first success.
fn sample_of(cache: &ActionsCache) -> Option<(Timestamp, ActionsView)> {
    cache.read(|sample| sample.map(|sample| (sample.at, sample.view.clone())))
}

/// Runs `body` while `refresher` runs. The refresher never finishes, so the result is `body`'s.
async fn alongside<T>(
    refresher: impl Future<Output = Infallible>,
    body: impl Future<Output = T>,
) -> T {
    tokio::select! {
        never = refresher => match never {},
        output = body => output,
    }
}

#[tokio::test]
async fn refreshes_once_per_interval_without_viewers() {
    let clock = start_clock();
    let scheduler = FakeScheduler::new().expect("the scheduler fake builds");
    scheduler.set_actions(view_of(&["a"]));
    let calls = scheduler.actions_calls();
    let cache = ActionsCache::default();
    let refresher = refresher_of(&scheduler, &clock, &cache);

    alongside(refresher.run(), async {
        // The first tick is immediate.
        calls.reached(1).await;
        assert_eq!(calls.get(), 1);
        assert_eq!(
            sample_of(&cache).map(|(_, view)| view),
            Some(view_of(&["a"]))
        );

        clock.advance(INTERVAL);
        calls.reached(2).await;
        assert_eq!(calls.get(), 2);

        clock.advance(INTERVAL);
        calls.reached(3).await;
        assert_eq!(calls.get(), 3);
    })
    .await;
}

#[tokio::test]
async fn read_is_none_until_the_first_success() {
    let clock = start_clock();
    let scheduler = FakeScheduler::new().expect("the scheduler fake builds");
    scheduler.fail_actions(true);
    let calls = scheduler.actions_calls();
    let cache = ActionsCache::default();
    let refresher = refresher_of(&scheduler, &clock, &cache);

    alongside(refresher.run(), async {
        calls.reached(1).await;
        assert_eq!(calls.get(), 1);
        assert_eq!(sample_of(&cache), None);

        scheduler.fail_actions(false);
        scheduler.set_actions(view_of(&["a"]));
        clock.advance(INTERVAL);
        calls.reached(2).await;
        assert_eq!(calls.get(), 2);
        assert_eq!(sample_of(&cache), Some((clock.wall(), view_of(&["a"]))));
    })
    .await;
}

#[tokio::test]
async fn failed_refresh_keeps_previous_sample_and_its_time() {
    let clock = start_clock();
    let scheduler = FakeScheduler::new().expect("the scheduler fake builds");
    scheduler.set_actions(view_of(&["a"]));
    let calls = scheduler.actions_calls();
    let cache = ActionsCache::default();
    let refresher = refresher_of(&scheduler, &clock, &cache);

    alongside(refresher.run(), async {
        // The tick at 0 succeeds at the start time.
        let start = clock.wall();
        calls.reached(1).await;
        assert_eq!(sample_of(&cache), Some((start, view_of(&["a"]))));

        // The tick at 1 fails: the sample and its time stay.
        scheduler.fail_actions(true);
        scheduler.set_actions(view_of(&["b"]));
        clock.advance(INTERVAL);
        calls.reached(2).await;
        assert_eq!(calls.get(), 2);
        assert_eq!(sample_of(&cache), Some((start, view_of(&["a"]))));

        // The tick at 2 succeeds at the wall time of that refresh, replacing the content.
        scheduler.fail_actions(false);
        clock.advance(INTERVAL);
        calls.reached(3).await;
        assert_eq!(calls.get(), 3);
        assert_eq!(sample_of(&cache), Some((clock.wall(), view_of(&["b"]))));
    })
    .await;
}

#[tokio::test]
async fn sample_carries_the_wall_time_of_its_refresh() {
    let clock = start_clock();
    let scheduler = FakeScheduler::new().expect("the scheduler fake builds");
    scheduler.set_actions(view_of(&["a"]));
    let calls = scheduler.actions_calls();
    let cache = ActionsCache::default();
    let refresher = refresher_of(&scheduler, &clock, &cache);

    alongside(refresher.run(), async {
        calls.reached(1).await;
        assert_eq!(sample_of(&cache).map(|(at, _)| at), Some(clock.wall()));

        // The refresh at the next tick reads the clock as it stands then. A wake a whole
        // period late delays the next tick, so exactly two refreshes run.
        clock.advance(Duration::from_secs(5));
        scheduler.set_actions(view_of(&["c", "d"]));
        calls.reached(2).await;
        assert_eq!(calls.get(), 2);
        assert_eq!(
            sample_of(&cache),
            Some((clock.wall(), view_of(&["c", "d"])))
        );
    })
    .await;
}

#[tokio::test]
async fn a_failed_refresh_withdraws_the_counts_of_the_sample_it_keeps() {
    let clock = start_clock();
    let scheduler = FakeScheduler::new().expect("the scheduler fake builds");
    scheduler.set_actions(view_of(&["a"]));
    let calls = scheduler.actions_calls();
    let cache = ActionsCache::default();
    let refresher = refresher_of(&scheduler, &clock, &cache);

    alongside(refresher.run(), async {
        calls.reached(1).await;
        assert_eq!(
            counting(&cache),
            Some(standing_at(clock.wall(), Duration::ZERO))
        );

        scheduler.fail_actions(true);
        clock.advance(INTERVAL);
        calls.reached(2).await;
        assert_eq!(
            counting(&cache),
            Some(Counting::Withdrawn),
            "old counts must not stand"
        );
        assert_eq!(
            sample_of(&cache).map(|(_, view)| view),
            Some(view_of(&["a"])),
            "the listing stays, with its own time"
        );

        scheduler.fail_actions(false);
        clock.advance(INTERVAL);
        calls.reached(3).await;
        assert_eq!(
            counting(&cache),
            Some(standing_at(clock.wall(), Duration::ZERO))
        );
    })
    .await;
}

#[tokio::test]
async fn a_sample_says_a_build_waits_on_nothing_only_once_the_controller_has_led_for_the_settling_period()
 {
    let clock = start_clock();
    let scheduler = FakeScheduler::new().expect("the scheduler fake builds");
    scheduler.set_actions(view_of(&["a"]));
    let calls = scheduler.actions_calls();
    let cache = ActionsCache::default();
    let leading = Leading::default();
    let refresher = settling_refresher(
        &scheduler,
        &clock,
        &cache,
        settling(&leading, Duration::from_secs(3), Duration::from_secs(2)),
        BuildsCell::new(&BuildsConfig::default()),
    );

    alongside(refresher.run(), async {
        calls.reached(1).await;
        assert_eq!(
            counting(&cache),
            Some(Counting::Standing { idle_before: None }),
            "a controller that does not lead"
        );

        leading.set(clock.wall());
        clock.advance(INTERVAL);
        calls.reached(2).await;
        assert_eq!(
            counting(&cache),
            Some(Counting::Standing { idle_before: None }),
            "led for 1 s of 3 s"
        );

        clock.advance(INTERVAL);
        calls.reached(3).await;
        assert_eq!(
            counting(&cache),
            Some(Counting::Standing { idle_before: None }),
            "led for 2 s of 3 s"
        );

        clock.advance(INTERVAL);
        calls.reached(4).await;
        assert_eq!(
            counting(&cache),
            Some(standing_at(clock.wall(), Duration::from_secs(2))),
            "led for the whole period, so a build idle for 2 s waits on nothing"
        );
    })
    .await;
}

#[tokio::test]
async fn a_refresh_marks_the_builds_that_wait_active() {
    use gang_spi::{CallOutcome, Observation, Rpc};

    let clock = start_clock();
    let scheduler = FakeScheduler::new().expect("the scheduler fake builds");
    let builds_config = BuildsConfig {
        max_live: std::num::NonZeroUsize::new(2).expect("two"),
        ..BuildsConfig::default()
    };
    let builds = BuildsCell::new(&builds_config);
    let origin = |invocation: &str| gang_spi::Origin {
        build: gang_types::BuildKey {
            principal: Arc::new("example-idp:alice".parse().expect("principal")),
            invocation: invocation.parse().expect("invocation"),
        },
        correlated: None,
        tool: None,
        target: None,
        mnemonic: None,
    };
    let observe = |at: u64, origin: &gang_spi::Origin| {
        builds.observe(
            Timestamp::from_unix_millis(at),
            &Observation::Call(gang_spi::Call {
                origin: origin.clone(),
                rpc: Rpc::Execute,
                outcome: CallOutcome::Ok,
                transferred: gang_spi::Transferred::default(),
            }),
        );
    };
    let (oldest, newer, newcomer) = (origin("oldest"), origin("newer"), origin("newcomer"));
    observe(1, &oldest);
    observe(2, &newer);
    let oldest_id: BuildId = oldest.build.id();
    scheduler.set_actions(ActionsView {
        waiting: vec![BuildWaiting {
            build: oldest_id,
            queued: 1,
            running: 0,
        }],
        ..ActionsView::default()
    });
    let calls = scheduler.actions_calls();
    let cache = ActionsCache::default();
    let leading = Leading::default();
    leading.set(clock.wall());
    let refresher = settling_refresher(
        &scheduler,
        &clock,
        &cache,
        settling(&leading, Duration::ZERO, Duration::ZERO),
        builds.clone(),
    );

    alongside(refresher.run(), async {
        calls.reached(1).await;
        observe(3, &newcomer);
        let kept = |origin: &gang_spi::Origin| {
            builds
                .read(|builds| builds.get(origin.build.id(), Timestamp::from_unix_millis(4), None))
                .is_some()
        };
        assert!(kept(&oldest), "the build that waits outlives a newer one");
        assert!(!kept(&newer));
        assert!(kept(&newcomer));
    })
    .await;
}

/// A takeover seen through the whole chain: the refresher's samples, the publisher's frames and
/// the rule a client applies to them.
#[tokio::test]
async fn across_a_takeover_a_build_reads_unknown_then_queued_and_neither_only_once_settled() {
    use crate::api_builds_tests::observation;
    use crate::dashboard::Dashboard;
    use gang_config::DashboardConfig;
    use gang_state::{CacheBaseline, PassStatus};
    use gang_testkit::FakeRepository;
    use gang_wire::{BuildStatus, SkipReason, State};

    let clock = start_clock();
    let repository = FakeRepository::default();
    let dashboard = Dashboard::start(
        DashboardConfig::default(),
        "test".to_owned(),
        Duration::from_secs(1),
        0,
        &clock,
        &repository,
    )
    .await
    .expect("the dashboard starts");
    let (builds, sink, _observations) = BuildsCell::channel(&BuildsConfig::default());
    let mut publisher = dashboard.publisher(builds.clone(), sink, CacheBaseline::default());
    let scheduler = FakeScheduler::new().expect("the scheduler fake builds");
    let calls = scheduler.actions_calls();
    let leading = Leading::default();
    leading.set(clock.wall());
    // The dashboard samples every ten seconds and counts for thirty.
    let refresher = dashboard.refresher(
        &scheduler,
        &clock,
        &builds,
        settling(&leading, Duration::from_secs(25), Duration::from_secs(5)),
    );
    let fleets = crate::test_support::fleets();
    let (queued, idle) = (observation("queued"), observation("idle"));
    let status_of = |publisher: &mut crate::publish::StatePublisher,
                     build: &gang_spi::Observation| {
        publisher.publish(
            clock.wall(),
            PassStatus::Skipped {
                reason: SkipReason::SchedulerUnavailable,
                error: None,
            },
            &[],
            fleets.catalog(),
            &[],
        );
        let bytes = dashboard.api().hub.state_json().expect("the state encodes");
        let state: State = serde_json::from_slice(&bytes).expect("the state parses");
        state.build_status(
            &format!("builds/{}", build.origin().build.id()),
            clock.wall(),
        )
    };

    alongside(refresher.run(), async {
        // The new controller has seen no call of either build and no stream attached.
        calls.reached(1).await;
        assert_eq!(status_of(&mut publisher, &queued), BuildStatus::Unknown);

        // The builds' streams attach again: a Execute call is observed for each, and one build
        // has a queued action. That one is certain, the other is not yet.
        builds.observe(clock.wall(), &queued);
        builds.observe(clock.wall(), &idle);
        scheduler.set_actions(ActionsView {
            waiting: vec![BuildWaiting {
                build: queued.origin().build.id(),
                queued: 1,
                running: 0,
            }],
            ..ActionsView::default()
        });
        clock.advance(Duration::from_secs(10));
        calls.reached(2).await;
        assert_eq!(status_of(&mut publisher, &queued), BuildStatus::Queued);
        assert_eq!(status_of(&mut publisher, &idle), BuildStatus::Unknown);

        // 20 s of 25 s: still not settled.
        clock.advance(Duration::from_secs(10));
        calls.reached(3).await;
        assert_eq!(status_of(&mut publisher, &idle), BuildStatus::Unknown);

        // 30 s: settled, so the build with no stream waits on nothing.
        clock.advance(Duration::from_secs(10));
        calls.reached(4).await;
        assert_eq!(status_of(&mut publisher, &idle), BuildStatus::Neither);
        assert_eq!(status_of(&mut publisher, &queued), BuildStatus::Queued);
    })
    .await;
}

/// What the scheduler gives a client to come back after its last stream on an action dropped.
const CLIENT_RETURN: Duration = Duration::from_secs(25);

/// The scheduler's totals when each build of `rows` waits on `queued` queued and `running`
/// running actions.
fn waiting_view(rows: &[(&gang_spi::Observation, u32, u32)]) -> ActionsView {
    let mut waiting: Vec<BuildWaiting> = rows
        .iter()
        .map(|(build, queued, running)| BuildWaiting {
            build: build.origin().build.id(),
            queued: *queued,
            running: *running,
        })
        .collect();
    waiting.sort_by_key(|row| row.build);
    ActionsView {
        waiting,
        ..ActionsView::default()
    }
}

async fn started_dashboard(
    config: gang_config::DashboardConfig,
    clock: &Arc<TestClock>,
) -> crate::dashboard::Dashboard {
    crate::dashboard::Dashboard::start(
        config,
        "test".to_owned(),
        Duration::from_secs(1),
        0,
        clock,
        &gang_testkit::FakeRepository::default(),
    )
    .await
    .expect("the dashboard starts")
}

/// Publishes one pass and returns the state the viewers read.
fn published(
    dashboard: &crate::dashboard::Dashboard,
    publisher: &mut crate::publish::StatePublisher,
    clock: &Arc<TestClock>,
) -> gang_wire::State {
    publisher.publish(
        clock.wall(),
        gang_state::PassStatus::Skipped {
            reason: gang_wire::SkipReason::SchedulerUnavailable,
            error: None,
        },
        &[],
        crate::test_support::fleets().catalog(),
        &[],
    );
    let bytes = dashboard.api().hub.state_json().expect("the state encodes");
    serde_json::from_slice(&bytes).expect("the state parses")
}

fn status_of(
    state: &gang_wire::State,
    build: &gang_spi::Observation,
    clock: &Arc<TestClock>,
) -> gang_wire::BuildStatus {
    state.build_status(
        &format!("builds/{}", build.origin().build.id()),
        clock.wall(),
    )
}

/// A build whose last stream on an action dropped is not idle: the scheduler keeps the action
/// for `client_action_timeout`, so Bazel can still come back with `WaitExecution`.
#[tokio::test]
async fn a_build_whose_only_stream_dropped_is_unknown_until_the_client_has_had_time_to_return() {
    use crate::api_builds_tests::observation;
    use gang_state::CacheBaseline;
    use gang_wire::BuildStatus;

    let clock = start_clock();
    let dashboard = started_dashboard(gang_config::DashboardConfig::default(), &clock).await;
    let (builds, sink, _observations) = BuildsCell::channel(&BuildsConfig::default());
    let mut publisher = dashboard.publisher(builds.clone(), sink, CacheBaseline::default());
    let scheduler = FakeScheduler::new().expect("the scheduler fake builds");
    let calls = scheduler.actions_calls();
    let leading = Leading::default();
    leading.set(clock.wall());
    let refresher = dashboard.refresher(
        &scheduler,
        &clock,
        &builds,
        settling(&leading, Duration::ZERO, CLIENT_RETURN),
    );
    let build = observation("drops");
    builds.observe(clock.wall(), &build);
    scheduler.set_actions(waiting_view(&[(&build, 0, 1)]));

    alongside(refresher.run(), async {
        calls.reached(1).await;
        let state = published(&dashboard, &mut publisher, &clock);
        assert_eq!(status_of(&state, &build, &clock), BuildStatus::Executing);

        // Every stream of the build drops while its action keeps running: the sample has no
        // row for it, and that proves nothing until the client has had time to come back.
        scheduler.set_actions(waiting_view(&[]));
        for (call, elapsed) in [(2, 10), (3, 20)] {
            clock.advance(Duration::from_secs(10));
            calls.reached(call).await;
            let state = published(&dashboard, &mut publisher, &clock);
            assert_eq!(
                status_of(&state, &build, &clock),
                BuildStatus::Unknown,
                "{elapsed} s after the last stream"
            );
        }

        clock.advance(Duration::from_secs(10));
        calls.reached(4).await;
        let state = published(&dashboard, &mut publisher, &clock);
        assert_eq!(
            status_of(&state, &build, &clock),
            BuildStatus::Neither,
            "30 s after the last stream, past the {CLIENT_RETURN:?} a client has to return"
        );
    })
    .await;
}

/// The same for a build that only joined an action while its first submitter stays attached:
/// the action still has a watcher, so a flag on actions without one would not see it.
#[tokio::test]
async fn a_joined_build_whose_stream_dropped_is_unknown_while_the_first_submitter_stays() {
    use crate::api_builds_tests::observation;
    use gang_state::CacheBaseline;
    use gang_wire::BuildStatus;

    let clock = start_clock();
    let dashboard = started_dashboard(gang_config::DashboardConfig::default(), &clock).await;
    let (builds, sink, _observations) = BuildsCell::channel(&BuildsConfig::default());
    let mut publisher = dashboard.publisher(builds.clone(), sink, CacheBaseline::default());
    let scheduler = FakeScheduler::new().expect("the scheduler fake builds");
    let calls = scheduler.actions_calls();
    let leading = Leading::default();
    leading.set(clock.wall());
    let refresher = dashboard.refresher(
        &scheduler,
        &clock,
        &builds,
        settling(&leading, Duration::ZERO, CLIENT_RETURN),
    );
    let (submitter, joiner) = (observation("submitter"), observation("joiner"));
    builds.observe(clock.wall(), &submitter);
    builds.observe(clock.wall(), &joiner);
    scheduler.set_actions(waiting_view(&[(&submitter, 0, 1), (&joiner, 0, 1)]));

    alongside(refresher.run(), async {
        calls.reached(1).await;
        let state = published(&dashboard, &mut publisher, &clock);
        assert_eq!(status_of(&state, &joiner, &clock), BuildStatus::Executing);

        scheduler.set_actions(waiting_view(&[(&submitter, 0, 1)]));
        for call in [2, 3] {
            clock.advance(Duration::from_secs(10));
            calls.reached(call).await;
            let state = published(&dashboard, &mut publisher, &clock);
            assert_eq!(status_of(&state, &joiner, &clock), BuildStatus::Unknown);
            assert_eq!(
                status_of(&state, &submitter, &clock),
                BuildStatus::Executing
            );
        }

        clock.advance(Duration::from_secs(10));
        calls.reached(4).await;
        let state = published(&dashboard, &mut publisher, &clock);
        assert_eq!(status_of(&state, &joiner, &clock), BuildStatus::Neither);
        assert_eq!(
            status_of(&state, &submitter, &clock),
            BuildStatus::Executing
        );
    })
    .await;
}

/// A build that only waits is active, however long: it keeps its row, reads ACTIVE and is the
/// last the store evicts.
#[tokio::test]
async fn a_build_that_only_waits_stays_in_the_state_active_and_is_evicted_after_idle_ones() {
    use crate::api_builds_tests::observation;
    use gang_state::CacheBaseline;
    use gang_wire::{BuildState, BuildStatus};

    let clock = start_clock();
    // A one-minute window, builds idle after 30 s, room for two.
    let dashboard = started_dashboard(
        gang_config::DashboardConfig {
            history_window: NonZeroDuration::from_secs(60),
            ..gang_config::DashboardConfig::default()
        },
        &clock,
    )
    .await;
    let (builds, sink, _observations) = BuildsCell::channel(&BuildsConfig {
        idle_after: NonZeroDuration::from_secs(30),
        max_live: std::num::NonZeroUsize::MIN.saturating_add(1),
        ..BuildsConfig::default()
    });
    let mut publisher = dashboard.publisher(builds.clone(), sink, CacheBaseline::default());
    let scheduler = FakeScheduler::new().expect("the scheduler fake builds");
    let calls = scheduler.actions_calls();
    let leading = Leading::default();
    leading.set(clock.wall());
    let refresher = dashboard.refresher(
        &scheduler,
        &clock,
        &builds,
        settling(&leading, Duration::ZERO, CLIENT_RETURN),
    );
    let (queued, idle, newcomer) = (
        observation("queued"),
        observation("idle"),
        observation("newcomer"),
    );
    builds.observe(clock.wall(), &queued);
    builds.observe(clock.wall(), &idle);
    scheduler.set_actions(waiting_view(&[(&queued, 1, 0)]));

    alongside(refresher.run(), async {
        calls.reached(1).await;
        for call in 2..=13 {
            clock.advance(Duration::from_secs(10));
            calls.reached(call).await;
        }
        // 120 s: twice the window and four times `idle_after` without a call of the build.
        let state = published(&dashboard, &mut publisher, &clock);
        let name = format!("builds/{}", queued.origin().build.id());
        let row = state
            .builds
            .iter()
            .find(|build| build.name == name)
            .expect("a build that waits stays in the state");
        assert_eq!(row.state, BuildState::Active);
        assert_eq!(status_of(&state, &queued, &clock), BuildStatus::Queued);
        assert!(
            state
                .builds
                .iter()
                .all(|build| build.name != format!("builds/{}", idle.origin().build.id())),
            "the idle build left the window"
        );

        builds.observe(clock.wall(), &newcomer);
        let kept = |build: &gang_spi::Observation| {
            builds
                .read(|builds| builds.get(build.origin().build.id(), clock.wall(), None))
                .is_some()
        };
        assert!(kept(&queued), "the build that waits outlives the idle one");
        assert!(!kept(&idle));
        assert!(kept(&newcomer));
    })
    .await;
}
