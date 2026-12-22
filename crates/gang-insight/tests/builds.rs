//! Integration tests for in-memory build summaries.

use std::cmp::Reverse;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;

use gang_clock::Timestamp;
use gang_config::BuildsConfig;
use gang_insight::{BuildFilter, Builds};
use gang_spi::{
    BuildWaiting, Call, CallOutcome, Executed, ExecutionTimes, Observation, Origin, Phase,
    QueueEnd, Queued, Rpc, Transferred, WaitingCounts,
};
use gang_types::{BuildKey, Digest};
use gang_wire::{BuildState, Waiting};

fn time(ms: u64) -> Timestamp {
    Timestamp::from_unix_millis(ms)
}
fn origin(principal: &str, invocation: &str) -> Result<Origin, Box<dyn std::error::Error>> {
    Ok(Origin {
        build: BuildKey {
            principal: Arc::new(format!("example-idp:{principal}").parse()?),
            invocation: invocation.parse()?,
        },
        correlated: None,
        tool: None,
        target: None,
        mnemonic: None,
    })
}
fn call(origin: &Origin, rpc: Rpc, outcome: CallOutcome) -> Observation {
    Observation::Call(Call {
        origin: origin.clone(),
        rpc,
        outcome,
        transferred: Transferred::default(),
    })
}
fn queued(origin: &Origin, start: u64, end: u64, how: QueueEnd) -> Observation {
    Observation::Queued(Queued {
        origin: Arc::new(origin.clone()),
        digest: Digest::from_bytes(format!("{start}/{end}").as_bytes()),
        wait: Phase {
            start: time(start),
            end: time(end),
        },
        end: how,
    })
}
fn executed(origin: &Origin, start: u64, span: u64, exit_code: i32) -> Observation {
    let t = |offset| time(start + offset);
    Observation::Executed(Executed {
        origin: Arc::new(origin.clone()),
        digest: format!("{start}/{span}"),
        worker: None,
        exit_code,
        error: false,
        times: ExecutionTimes {
            queued: Some(Phase {
                start: t(0),
                end: t(4_000),
            }),
            input_fetch: Some(Phase {
                start: t(4_000),
                end: t(5_000),
            }),
            executing: Some(Phase {
                start: t(5_000),
                end: t(15_000),
            }),
            output_upload: Some(Phase {
                start: t(15_000),
                end: t(17_000),
            }),
            whole: Some(Phase {
                start: t(0),
                end: t(span),
            }),
        },
    })
}

#[test]
fn hit_and_miss_count_in_their_build() {
    let mut builds = Builds::new(&BuildsConfig::default());
    let mut alice = origin("alice", "inv-1").unwrap();
    alice.target = Some("//pkg:target".parse().unwrap());
    builds.observe(
        time(0),
        &call(&alice, Rpc::GetActionResult, CallOutcome::Ok),
    );
    builds.observe(
        time(1),
        &call(&alice, Rpc::GetActionResult, CallOutcome::NotFound),
    );
    let row = builds.get(alice.build.id(), time(1), None).unwrap();
    assert_eq!((row.usage.cache.hits, row.usage.cache.misses), (1, 1));
    assert_eq!(
        (
            row.missed_targets[0].target.as_str(),
            row.missed_targets[0].misses,
            row.missed_targets[0].overestimate
        ),
        ("//pkg:target", 1, 0)
    );
    let other = origin("alice", "inv-2").unwrap();
    builds.observe(
        time(2),
        &call(&other, Rpc::GetActionResult, CallOutcome::Ok),
    );
    assert_eq!(
        builds
            .list(&BuildFilter::default(), time(2), None, usize::MAX, None)
            .0
            .len(),
        2
    );
}

#[test]
fn same_invocation_other_principal_is_another_build() {
    let mut builds = Builds::new(&BuildsConfig::default());
    let alice = origin("alice", "same").unwrap();
    let bob = origin("bob", "same").unwrap();
    builds.observe(
        time(0),
        &call(&alice, Rpc::GetActionResult, CallOutcome::Ok),
    );
    builds.observe(
        time(1),
        &call(&bob, Rpc::GetActionResult, CallOutcome::NotFound),
    );
    assert_eq!(
        builds
            .list(&BuildFilter::default(), time(1), None, usize::MAX, None)
            .0
            .len(),
        2
    );
    let cache = builds
        .get(alice.build.id(), time(1), None)
        .unwrap()
        .usage
        .cache;
    assert_eq!((cache.hits, cache.misses), (1, 0));
}

#[test]
fn queued_and_executing_from_an_execution() {
    let mut builds = Builds::new(&BuildsConfig::default());
    let o = origin("alice", "exec").unwrap();
    builds.observe(time(0), &call(&o, Rpc::Execute, CallOutcome::Ok));
    builds.observe(time(18_000), &executed(&o, 0, 18_000, 0));
    builds.observe(time(18_000), &executed(&o, 0, 18_000, 1));
    let row = builds.get(o.build.id(), time(18_000), None).unwrap();
    let a = &row.slowest[0];
    assert_eq!(
        (
            a.queued,
            a.input_fetch,
            a.executing,
            a.output_upload,
            a.span
        ),
        (
            Duration::from_secs(4),
            Duration::from_secs(1),
            Duration::from_secs(10),
            Duration::from_secs(2),
            Duration::from_secs(18)
        )
    );
    assert_eq!(
        (row.usage.executions.completed, row.usage.executions.failed),
        (1, 1)
    );
    assert_eq!(row.usage.action_time.executing, Duration::from_secs(20));
    assert_eq!(
        row.usage.action_time.queued,
        Duration::ZERO,
        "queue time comes from queue waits, so completing an action must not add it again"
    );
}

#[test]
fn an_action_cancelled_while_queued_still_reports_its_queue_time() {
    let mut builds = Builds::new(&BuildsConfig::default());
    let o = origin("alice", "cancelled").unwrap();
    let forty_minutes = 40 * 60 * 1_000;
    builds.observe(time(0), &call(&o, Rpc::Execute, CallOutcome::Ok));
    builds.observe(
        time(forty_minutes),
        &queued(&o, 0, forty_minutes, QueueEnd::Cancelled),
    );
    let row = builds.get(o.build.id(), time(forty_minutes), None).unwrap();
    assert_eq!(
        row.usage.action_time.queued,
        Duration::from_mins(40),
        "a build whose actions sat in the queue and were cancelled must not report queued: 0s"
    );
    assert_eq!(
        (row.usage.executions.completed, row.usage.executions.failed),
        (0, 0),
        "an action that never ran is neither completed nor failed"
    );
    let timeline = row.timeline.unwrap();
    assert_eq!(
        timeline.buckets.iter().map(|b| b.queued).sum::<Duration>(),
        Duration::from_mins(40)
    );
}

#[test]
fn flood_keeps_the_record_bounded_and_slowest_exact() {
    let config = BuildsConfig::default();
    let mut builds = Builds::new(&config);
    let mut o = origin("alice", "flood").unwrap();
    builds.observe(time(0), &call(&o, Rpc::Execute, CallOutcome::Ok));
    let mut seed = 123_u64;
    let mut all = Vec::new();
    for i in 0..10_000_u64 {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        let span = seed % 100_000;
        o.target = Some(format!("//pkg:t{i}").parse().unwrap());
        o.mnemonic = Some(format!("mnemonic{i}").parse().unwrap());
        let observation = executed(&o, i, span, 0);
        if let Observation::Executed(action) = &observation {
            all.push((span, action.digest.clone()));
        }
        builds.observe(time(200_000), &observation);
        builds.observe(
            time(200_000),
            &call(&o, Rpc::GetActionResult, CallOutcome::NotFound),
        );
    }
    all.sort_by_key(|item| Reverse(item.0));
    let row = builds.get(o.build.id(), time(200_000), None).unwrap();
    assert_eq!(
        row.slowest
            .iter()
            .map(|a| (u64::try_from(a.span.as_millis()).unwrap(), a.digest.clone()))
            .collect::<Vec<_>>(),
        all[..config.slowest_actions.get()]
    );
    assert!(row.mnemonics.len() <= config.mnemonics.get());
    assert!(row.missed_targets.len() <= config.targets.get());
    assert!(row.slowest.len() <= config.slowest_actions.get());
    assert!(row.timeline.unwrap().buckets.len() <= config.timeline_buckets.get());
}

#[test]
fn the_257th_build_drops_the_least_recently_active() {
    let mut builds = Builds::new(&BuildsConfig::default());
    let keys: Vec<_> = (0..257)
        .map(|i| origin("alice", &format!("inv-{i}")).unwrap())
        .collect();
    for (i, o) in keys.iter().enumerate() {
        builds.observe(
            time(u64::try_from(i).unwrap()),
            &call(o, Rpc::Execute, CallOutcome::Ok),
        );
    }
    assert!(builds.get(keys[0].build.id(), time(300), None).is_none());
    for o in &keys[1..] {
        assert!(builds.get(o.build.id(), time(300), None).is_some());
    }
    builds.observe(time(301), &call(&keys[1], Rpc::Execute, CallOutcome::Ok));
    assert_eq!(
        builds
            .list(&BuildFilter::default(), time(301), None, usize::MAX, None)
            .0
            .len(),
        256
    );
}

#[test]
fn timeline_doubling_conserves_totals() {
    let config = BuildsConfig {
        timeline_buckets: NonZeroUsize::new(3).unwrap(),
        ..BuildsConfig::default()
    };
    let mut builds = Builds::new(&config);
    let o = origin("alice", "timeline").unwrap();
    builds.observe(time(0), &call(&o, Rpc::GetActionResult, CallOutcome::Ok));
    builds.observe(time(4_000), &queued(&o, 0, 4_000, QueueEnd::Dispatched));
    builds.observe(time(18_000), &executed(&o, 0, 18_000, 0));
    builds.observe(
        time(1_000_000),
        &call(&o, Rpc::GetActionResult, CallOutcome::NotFound),
    );
    let timeline = builds
        .get(o.build.id(), time(1_000_000), None)
        .unwrap()
        .timeline
        .unwrap();
    assert!(timeline.step > Duration::from_secs(1));
    assert!(timeline.buckets.len() <= 3);
    assert_eq!(timeline.buckets.iter().map(|b| b.hits).sum::<u64>(), 1);
    assert_eq!(timeline.buckets.iter().map(|b| b.misses).sum::<u64>(), 1);
    assert_eq!(
        timeline.buckets.iter().map(|b| b.queued).sum::<Duration>(),
        Duration::from_secs(4)
    );
    assert_eq!(
        timeline
            .buckets
            .iter()
            .map(|b| b.executing)
            .sum::<Duration>(),
        Duration::from_secs(10)
    );
}

#[test]
fn idle_after_without_observation() {
    let config = BuildsConfig::default();
    let mut builds = Builds::new(&config);
    let o = origin("alice", "idle").unwrap();
    builds.observe(time(1_000), &call(&o, Rpc::Execute, CallOutcome::Ok));
    let idle = config.idle_after.as_millis();
    assert_eq!(
        builds
            .get(o.build.id(), time(1_000 + idle - 1), None)
            .unwrap()
            .state,
        BuildState::Active
    );
    assert_eq!(
        builds
            .get(o.build.id(), time(1_000 + idle), None)
            .unwrap()
            .state,
        BuildState::Idle
    );
}

#[test]
fn lost_observations_count_as_unrecorded() {
    let mut builds = Builds::new(&BuildsConfig::default());
    let o = origin("alice", "lost").unwrap();
    builds.lose(time(10), &o.build, 3);
    builds.lose(time(20), &o.build, 4);
    let row = builds.get(o.build.id(), time(20), None).unwrap();
    assert_eq!(
        (row.unrecorded, row.start_time, row.last_active_time),
        (7, time(10), time(20))
    );
}

#[test]
fn lost_observations_saturate_at_u64_max() {
    let mut builds = Builds::new(&BuildsConfig::default());
    let o = origin("alice", "lost").unwrap();
    builds.lose(time(10), &o.build, u64::MAX);
    builds.lose(time(20), &o.build, u64::MAX);
    let row = builds.get(o.build.id(), time(20), None).unwrap();
    assert_eq!(row.unrecorded, u64::MAX);
}

#[test]
fn mnemonic_cap_and_call_outcomes() {
    let config = BuildsConfig {
        mnemonics: NonZeroUsize::new(1).unwrap(),
        ..BuildsConfig::default()
    };
    let mut builds = Builds::new(&config);
    let mut o = origin("alice", "mnemonics").unwrap();
    o.mnemonic = Some("first".parse().unwrap());
    builds.observe(time(0), &call(&o, Rpc::Execute, CallOutcome::Ok));
    o.mnemonic = Some("second".parse().unwrap());
    builds.observe(time(1), &call(&o, Rpc::Execute, CallOutcome::Error));
    o.mnemonic = None;
    builds.observe(time(2), &call(&o, Rpc::UpdateActionResult, CallOutcome::Ok));
    let row = builds.get(o.build.id(), time(2), None).unwrap();
    assert_eq!(row.mnemonics.len(), 1);
    assert_eq!(row.mnemonics[0].usage.executions.execute_calls, 1);
    let other = row.other_mnemonics.unwrap();
    assert_eq!(
        (other.executions.rejected, other.cache.uploaded_results),
        (1, 1)
    );
    assert_eq!(
        (
            row.usage.executions.execute_calls,
            row.usage.executions.rejected,
            row.usage.cache.uploaded_results
        ),
        (1, 1, 1)
    );
}

#[test]
fn transferred_bytes_fold_into_each_usage_without_cas_counters() {
    let config = BuildsConfig {
        mnemonics: NonZeroUsize::new(1).unwrap(),
        ..BuildsConfig::default()
    };
    let mut builds = Builds::new(&config);
    let mut o = origin("alice", "bytes").unwrap();
    o.mnemonic = Some("first".parse().unwrap());
    for outcome in [CallOutcome::Ok, CallOutcome::NotFound, CallOutcome::Error] {
        builds.observe(
            time(0),
            &Observation::Call(Call {
                origin: o.clone(),
                rpc: Rpc::Cas,
                outcome,
                transferred: Transferred {
                    uploaded: 7,
                    downloaded: 11,
                },
            }),
        );
    }
    o.mnemonic = Some("overflow".parse().unwrap());
    builds.observe(
        time(1),
        &Observation::Call(Call {
            origin: o.clone(),
            rpc: Rpc::GetActionResult,
            outcome: CallOutcome::Ok,
            transferred: Transferred {
                uploaded: 2,
                downloaded: 3,
            },
        }),
    );
    let row = builds.get(o.build.id(), time(1), None).unwrap();
    let cache = &row.usage.cache;
    assert_eq!((cache.uploaded_bytes, cache.downloaded_bytes), (23, 36));
    assert_eq!(
        (
            cache.hits,
            cache.misses,
            cache.errors,
            cache.uploaded_results
        ),
        (1, 0, 0, 0)
    );
    assert_eq!(
        (
            row.usage.executions.execute_calls,
            row.usage.executions.rejected
        ),
        (0, 0)
    );
    let cache = &row.mnemonics[0].usage.cache;
    assert_eq!(
        (
            cache.uploaded_bytes,
            cache.downloaded_bytes,
            cache.hits,
            cache.misses,
            cache.errors
        ),
        (21, 33, 0, 0, 0)
    );
    let other = row.other_mnemonics.unwrap();
    assert_eq!(
        (
            other.cache.uploaded_bytes,
            other.cache.downloaded_bytes,
            other.cache.hits
        ),
        (2, 3, 1)
    );
}

#[test]
fn recent_list_and_filter() {
    let mut builds = Builds::new(&BuildsConfig::default());
    let a = origin("alice", "a").unwrap();
    let mut b = origin("alice", "b").unwrap();
    b.correlated = Some("group".parse().unwrap());
    builds.observe(time(1), &call(&a, Rpc::Execute, CallOutcome::Ok));
    builds.observe(time(2), &call(&b, Rpc::Execute, CallOutcome::Ok));
    let rows = builds
        .list(&BuildFilter::default(), time(2), None, usize::MAX, None)
        .0;
    assert_eq!(
        rows.iter()
            .map(|r| r.invocation_id.as_str())
            .collect::<Vec<_>>(),
        ["b", "a"]
    );
    let text = format!(
        "principal = \"{}\" AND invocationId = \"b\" AND correlatedInvocationsId = \"group\"",
        rows[0].principal
    );
    assert_eq!(
        builds
            .list(&text.parse().unwrap(), time(2), None, usize::MAX, None)
            .0
            .len(),
        1
    );
    assert_eq!(
        builds
            .list(
                &"invocationId=\"b\"".parse().unwrap(),
                time(2),
                None,
                usize::MAX,
                None
            )
            .0
            .len(),
        1
    );
    for text in [
        "bogus = \"x\"",
        "invocationId = x",
        "invocationId = \"x\" AND invocationId = \"y\"",
        "principal = \"alice\"",
    ] {
        assert!(text.parse::<BuildFilter>().is_err());
    }
    let mut recent = vec![];
    builds.fill_recent(time(2), time(2), None, &mut recent);
    assert_eq!(recent.len(), 1);
    assert_eq!(recent[0].invocation_id, "b");
    assert!(recent[0].timeline.is_none());
    builds.fill_recent(time(0), time(2), None, &mut recent);
    assert_eq!(recent.len(), 2);
    assert!(recent[0].name < recent[1].name);
}

#[test]
fn list_pages_in_order_and_filters_before_limiting() {
    let mut builds = Builds::new(&BuildsConfig::default());
    let newest = origin("bob", "newest").unwrap();
    let oldest = origin("alice", "oldest").unwrap();
    let mut tied = [
        (origin("alice", "tied-a").unwrap(), "tied-a"),
        (origin("alice", "tied-b").unwrap(), "tied-b"),
        (origin("alice", "tied-c").unwrap(), "tied-c"),
    ];
    builds.observe(time(30), &call(&newest, Rpc::Execute, CallOutcome::Ok));
    builds.observe(time(10), &call(&oldest, Rpc::Execute, CallOutcome::Ok));
    for (origin, _) in &tied {
        builds.observe(time(20), &call(origin, Rpc::Execute, CallOutcome::Ok));
    }
    tied.sort_by_key(|(origin, _)| origin.build.id());

    let filter = BuildFilter::default();
    let (first, more) = builds.list(&filter, time(30), None, 2, None);
    assert_eq!(
        first
            .iter()
            .map(|row| row.invocation_id.as_str())
            .collect::<Vec<_>>(),
        ["newest", tied[0].1]
    );
    assert!(more);
    let (second, more) = builds.list(
        &filter,
        time(30),
        Some((time(20), tied[0].0.build.id())),
        2,
        None,
    );
    assert_eq!(
        second
            .iter()
            .map(|row| row.invocation_id.as_str())
            .collect::<Vec<_>>(),
        [tied[1].1, tied[2].1]
    );
    assert!(more);
    let (third, more) = builds.list(
        &filter,
        time(30),
        Some((time(20), tied[2].0.build.id())),
        2,
        None,
    );
    assert_eq!(
        third
            .iter()
            .map(|row| row.invocation_id.as_str())
            .collect::<Vec<_>>(),
        ["oldest"]
    );
    assert!(!more);
    let (empty, more) = builds.list(
        &filter,
        time(30),
        Some((time(10), oldest.build.id())),
        2,
        None,
    );
    assert!(empty.is_empty());
    assert!(!more);

    let alice: BuildFilter = "principal=\"principals/example-idp%3aalice\""
        .parse()
        .unwrap();
    let (filtered, more) = builds.list(&alice, time(30), None, 2, None);
    assert_eq!(
        filtered
            .iter()
            .map(|row| row.invocation_id.as_str())
            .collect::<Vec<_>>(),
        [tied[0].1, tied[1].1]
    );
    assert!(more);
    let (remaining, more) = builds.list(
        &alice,
        time(30),
        Some((time(20), tied[1].0.build.id())),
        2,
        None,
    );
    assert_eq!(
        remaining
            .iter()
            .map(|row| row.invocation_id.as_str())
            .collect::<Vec<_>>(),
        [tied[2].1, "oldest"]
    );
    assert!(!more);
    let missing: BuildFilter = "invocationId=\"missing\"".parse().unwrap();
    let (empty, more) = builds.list(&missing, time(30), None, 2, None);
    assert!(empty.is_empty());
    assert!(!more);
    let (empty, more) = builds.list(&filter, time(30), None, 0, None);
    assert!(empty.is_empty());
    assert!(more);
    let (empty, more) = builds.list(&missing, time(30), None, 0, None);
    assert!(empty.is_empty());
    assert!(!more);
}

#[test]
fn absent_execution_phases_do_not_invent_time_or_slowest() {
    let mut builds = Builds::new(&BuildsConfig::default());
    let o = origin("alice", "partial").unwrap();
    let observation = Observation::Executed(Executed {
        origin: Arc::new(o.clone()),
        digest: "partial/1".to_owned(),
        worker: None,
        exit_code: 0,
        error: false,
        times: ExecutionTimes {
            queued: None,
            input_fetch: None,
            executing: Some(Phase {
                start: time(1_000),
                end: time(2_000),
            }),
            output_upload: None,
            whole: None,
        },
    });
    builds.observe(time(0), &call(&o, Rpc::Execute, CallOutcome::Ok));
    builds.observe(time(2_000), &observation);
    let row = builds.get(o.build.id(), time(2_000), None).unwrap();
    assert_eq!(row.usage.executions.completed, 1);
    assert_eq!(row.usage.action_time.queued, Duration::ZERO);
    assert_eq!(row.usage.action_time.input_fetch, Duration::ZERO);
    assert_eq!(row.usage.action_time.executing, Duration::from_secs(1));
    assert_eq!(row.usage.action_time.output_upload, Duration::ZERO);
    assert!(row.slowest.is_empty());
    let timeline = row.timeline.unwrap();
    assert_eq!(
        timeline
            .buckets
            .iter()
            .map(|b| b.executing)
            .sum::<Duration>(),
        Duration::from_secs(1)
    );
}

#[test]
fn missed_targets_replace_the_earliest_minimum() {
    let config = BuildsConfig {
        targets: NonZeroUsize::new(2).unwrap(),
        ..BuildsConfig::default()
    };
    let mut builds = Builds::new(&config);
    let mut o = origin("alice", "misses").unwrap();
    for target in ["a", "b", "c", "b", "d"] {
        o.target = Some(target.parse().unwrap());
        builds.observe(
            time(0),
            &call(&o, Rpc::GetActionResult, CallOutcome::NotFound),
        );
    }
    let row = builds.get(o.build.id(), time(0), None).unwrap();
    assert_eq!(
        row.missed_targets
            .iter()
            .map(|t| (t.target.as_str(), t.misses, t.overestimate))
            .collect::<Vec<_>>(),
        [("d", 3, 2), ("c", 2, 1)]
    );
}

#[test]
fn filter_normalizes_principals_and_validates_invocations() {
    let mut builds = Builds::new(&BuildsConfig::default());
    let o = origin("alice", "build").unwrap();
    builds.observe(time(0), &call(&o, Rpc::Execute, CallOutcome::Ok));
    let filter: BuildFilter =
        "  principal=\"principals/example-idp%3aalice\" AND   invocationId=\"build\""
            .parse()
            .unwrap();
    assert_eq!(
        builds
            .list(&filter, time(0), None, usize::MAX, None)
            .0
            .len(),
        1
    );
    for field in ["invocationId", "correlatedInvocationsId"] {
        for value in [String::new(), "invalid\nid".to_owned(), "x".repeat(65)] {
            assert!(
                format!("{field}=\"{value}\"")
                    .parse::<BuildFilter>()
                    .is_err()
            );
        }
    }
}

fn waiting_row(origin: &Origin, queued: u32, running: u32) -> BuildWaiting {
    BuildWaiting {
        build: origin.build.id(),
        queued,
        running,
    }
}

fn sorted(mut rows: Vec<BuildWaiting>) -> Vec<BuildWaiting> {
    rows.sort_by_key(|row| row.build);
    rows
}

fn complete(rows: &[BuildWaiting]) -> WaitingCounts<'_> {
    WaitingCounts {
        rows,
        complete: true,
    }
}

fn partial(rows: &[BuildWaiting]) -> WaitingCounts<'_> {
    WaitingCounts {
        rows,
        complete: false,
    }
}

#[test]
fn counts_come_from_the_sample_and_are_absent_without_one() {
    let mut builds = Builds::new(&BuildsConfig::default());
    let waits = origin("alice", "waits").unwrap();
    let idle = origin("alice", "idle").unwrap();
    builds.observe(time(1), &call(&waits, Rpc::Execute, CallOutcome::Ok));
    builds.observe(time(1), &call(&idle, Rpc::Execute, CallOutcome::Ok));
    let rows = sorted(vec![waiting_row(&waits, 2, 1)]);

    let get = |o: &Origin, counts| builds.get(o.build.id(), time(2), counts).unwrap().waiting;
    assert_eq!(get(&waits, None), None, "no sample, no counts");
    assert_eq!(get(&idle, None), None);
    let counted = Some(Waiting {
        queued: 2,
        running: 1,
    });
    assert_eq!(get(&waits, Some(complete(&rows))), counted);
    assert_eq!(
        get(&idle, Some(complete(&rows))),
        Some(Waiting::default()),
        "a build a complete sample does not name measured zero"
    );
    assert_eq!(
        get(&waits, Some(partial(&rows))),
        counted,
        "a count that exists stands"
    );
    assert_eq!(
        get(&idle, Some(partial(&rows))),
        None,
        "without a count, an incomplete sample cannot say that nothing waits"
    );

    let filter = BuildFilter::default();
    let (listed, _) = builds.list(&filter, time(2), None, usize::MAX, Some(complete(&rows)));
    for row in listed {
        let expected = if row.invocation_id == "waits" { 2 } else { 0 };
        assert_eq!(row.waiting.unwrap().queued, expected, "{}", row.name);
    }
    let (unvouched, _) = builds.list(&filter, time(2), None, usize::MAX, None);
    assert!(unvouched.iter().all(|row| row.waiting.is_none()));
}

#[test]
fn a_waiting_build_keeps_its_row_after_the_recent_window() {
    let mut builds = Builds::new(&BuildsConfig::default());
    let waits = origin("alice", "waits").unwrap();
    let gone = origin("alice", "gone").unwrap();
    builds.observe(time(1), &call(&waits, Rpc::Execute, CallOutcome::Ok));
    builds.observe(time(1), &call(&gone, Rpc::Execute, CallOutcome::Ok));
    let rows = sorted(vec![waiting_row(&waits, 1, 0)]);
    let mut recent = vec![];

    for counts in [Some(complete(&rows)), Some(partial(&rows))] {
        builds.fill_recent(time(1_000), time(2_000), counts, &mut recent);
        assert_eq!(
            recent
                .iter()
                .map(|row| row.invocation_id.as_str())
                .collect::<Vec<_>>(),
            ["waits"],
            "only the build that waits outlives the window"
        );
        assert_eq!(recent[0].waiting.unwrap().queued, 1);
    }

    builds.fill_recent(time(1_000), time(2_000), None, &mut recent);
    assert!(
        recent.is_empty(),
        "without a sample the window alone decides"
    );
}

fn keep_two() -> BuildsConfig {
    BuildsConfig {
        max_live: NonZeroUsize::MIN.saturating_add(1),
        ..BuildsConfig::default()
    }
}

#[test]
fn a_full_store_evicts_waiting_builds_last() {
    let mut builds = Builds::new(&keep_two());
    let waits = origin("alice", "waits").unwrap();
    let other = origin("alice", "other").unwrap();
    let newcomer = origin("alice", "newcomer").unwrap();
    builds.observe(time(1), &call(&waits, Rpc::Execute, CallOutcome::Ok));
    builds.observe(time(2), &call(&other, Rpc::Execute, CallOutcome::Ok));
    builds.hold_waiting(&[waiting_row(&waits, 1, 0)]);

    builds.observe(time(3), &call(&newcomer, Rpc::Execute, CallOutcome::Ok));

    let present = |builds: &Builds, o: &Origin| builds.get(o.build.id(), time(4), None).is_some();
    assert!(
        present(&builds, &waits),
        "the oldest build waits, so it stays"
    );
    assert!(
        !present(&builds, &other),
        "the build that waits on nothing goes"
    );
    assert!(present(&builds, &newcomer));
}

#[test]
fn when_every_build_waits_the_least_recently_active_goes_and_reads_unknown() {
    let mut builds = Builds::new(&keep_two());
    let first = origin("alice", "first").unwrap();
    let second = origin("alice", "second").unwrap();
    let newcomer = origin("alice", "newcomer").unwrap();
    builds.observe(time(1), &call(&first, Rpc::Execute, CallOutcome::Ok));
    builds.observe(time(2), &call(&second, Rpc::Execute, CallOutcome::Ok));
    let rows = sorted(vec![waiting_row(&first, 1, 0), waiting_row(&second, 0, 1)]);
    builds.hold_waiting(&rows);

    builds.observe(time(3), &call(&newcomer, Rpc::Execute, CallOutcome::Ok));

    assert!(
        builds
            .get(first.build.id(), time(4), Some(complete(&rows)))
            .is_none()
    );
    assert!(
        builds
            .get(second.build.id(), time(4), Some(complete(&rows)))
            .is_some()
    );
}

#[test]
fn a_new_sample_replaces_the_held_builds() {
    let mut builds = Builds::new(&keep_two());
    let first = origin("alice", "first").unwrap();
    let second = origin("alice", "second").unwrap();
    let newcomer = origin("alice", "newcomer").unwrap();
    builds.observe(time(1), &call(&first, Rpc::Execute, CallOutcome::Ok));
    builds.observe(time(2), &call(&second, Rpc::Execute, CallOutcome::Ok));
    builds.hold_waiting(&[waiting_row(&first, 1, 0)]);
    builds.hold_waiting(&[]);

    builds.observe(time(3), &call(&newcomer, Rpc::Execute, CallOutcome::Ok));

    assert!(
        builds.get(first.build.id(), time(4), None).is_none(),
        "a build that stopped waiting is no longer protected"
    );
}
