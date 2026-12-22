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
        Settling {
            leading,
            period: Duration::ZERO,
        },
        BuildsCell::new(&BuildsConfig::default()),
    )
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
        assert_eq!(counting(&cache), Some(Counting::Complete));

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
        assert_eq!(counting(&cache), Some(Counting::Complete));
    })
    .await;
}

#[tokio::test]
async fn a_sample_is_complete_only_once_the_controller_has_led_for_the_settling_period() {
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
        Settling {
            leading: leading.clone(),
            period: Duration::from_secs(3),
        },
        BuildsCell::new(&BuildsConfig::default()),
    );

    alongside(refresher.run(), async {
        calls.reached(1).await;
        assert_eq!(
            counting(&cache),
            Some(Counting::Attached),
            "a controller that does not lead"
        );

        leading.set(clock.wall());
        clock.advance(INTERVAL);
        calls.reached(2).await;
        assert_eq!(
            counting(&cache),
            Some(Counting::Attached),
            "led for 1 s of 3 s"
        );

        clock.advance(INTERVAL);
        calls.reached(3).await;
        assert_eq!(
            counting(&cache),
            Some(Counting::Attached),
            "led for 2 s of 3 s"
        );

        clock.advance(INTERVAL);
        calls.reached(4).await;
        assert_eq!(
            counting(&cache),
            Some(Counting::Complete),
            "led for the whole period"
        );
    })
    .await;
}

#[tokio::test]
async fn a_refresh_tells_the_builds_store_which_builds_wait() {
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
        Settling {
            leading,
            period: Duration::ZERO,
        },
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
        &leading,
        Duration::from_secs(25),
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
