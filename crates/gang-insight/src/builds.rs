use std::collections::HashMap;

use gang_clock::Timestamp;
use gang_config::BuildsConfig;
use gang_spi::{BuildWaiting, Observation, WaitingCounts};
use gang_types::{BuildId, BuildKey};
use gang_wire::{Build, BuildState, Waiting};

use crate::{BuildFilter, record::Record};

/// Bounded in-memory build summaries.
#[derive(Debug)]
pub struct Builds {
    config: BuildsConfig,
    records: HashMap<BuildKey, Record>,
    /// The builds that waited in the latest actions sample, sorted: eviction takes them last.
    waiting: Vec<BuildId>,
}

impl Builds {
    /// An empty store shaped by `config`.
    #[must_use]
    pub fn new(config: &BuildsConfig) -> Self {
        Self {
            config: config.clone(),
            records: HashMap::with_capacity(config.max_live.get()),
            waiting: Vec::new(),
        }
    }

    /// Replaces the builds that wait with those of `sample`, which [`Builds::get`],
    /// [`Builds::list`] and [`Builds::fill_recent`] report counts from: a build with a client
    /// stream attached to an action keeps its row until the stream detaches, whatever the
    /// retention.
    pub fn hold_waiting(&mut self, sample: &[BuildWaiting]) {
        self.waiting.clear();
        self.waiting.extend(sample.iter().map(|row| row.build));
    }

    fn record(&mut self, at: Timestamp, key: &BuildKey) -> &mut Record {
        if !self.records.contains_key(key)
            && self.records.len() == self.config.max_live.get()
            && let Some(oldest) = self
                .records
                .iter()
                .min_by_key(|(_, record)| {
                    (
                        self.waiting.binary_search(&record.id).is_ok(),
                        record.build.last_active_time,
                        record.id,
                    )
                })
                .map(|(key, _)| key.clone())
        {
            self.records.remove(&oldest);
        }
        self.records
            .entry(key.clone())
            .or_insert_with(|| Record::new(at, key, &self.config))
    }

    /// Folds an observation made at `at` into its build.
    pub fn observe(&mut self, at: Timestamp, observation: &Observation) {
        self.record(at, &observation.origin().build)
            .observe(at, observation);
    }

    /// Counts observations lost for a build at `at`.
    pub fn lose(&mut self, at: Timestamp, key: &BuildKey, count: u64) {
        let record = self.record(at, key);
        record.touch(at);
        record.build.unrecorded = record.build.unrecorded.saturating_add(count);
    }

    /// Returns the full view of a build as of `now`, with the counts of `waiting`.
    ///
    /// `waiting` is the actions sample the counts come from, or `None` when the caller cannot
    /// vouch for one: the view then carries no counts.
    #[must_use]
    pub fn get(
        &self,
        id: BuildId,
        now: Timestamp,
        waiting: Option<WaitingCounts<'_>>,
    ) -> Option<Build> {
        let record = self.records.values().find(|record| record.id == id)?;
        let mut build = record.view();
        build.state = self.state(build.last_active_time, now);
        build.waiting = waiting_of(waiting, id);
        Some(build)
    }

    /// Returns matching basic views ordered by latest activity, then ascending ID.
    ///
    /// A cursor excludes the specified row and everything before it in that order.
    /// The boolean indicates whether more matching rows remain after this page,
    /// including when `limit` is zero.
    #[must_use]
    pub fn list(
        &self,
        filter: &BuildFilter,
        now: Timestamp,
        cursor: Option<(Timestamp, BuildId)>,
        limit: usize,
        waiting: Option<WaitingCounts<'_>>,
    ) -> (Vec<Build>, bool) {
        let mut records: Vec<&Record> = self
            .records
            .values()
            .filter(|record| {
                filter.matches(&record.build)
                    && match cursor {
                        Some((time, id)) => {
                            record.build.last_active_time < time
                                || (record.build.last_active_time == time && record.id > id)
                        }
                        None => true,
                    }
            })
            .collect();
        let compare = |a: &&Record, b: &&Record| {
            b.build
                .last_active_time
                .cmp(&a.build.last_active_time)
                .then_with(|| a.id.cmp(&b.id))
        };
        let more = records.len() > limit;
        if limit == 0 {
            records.clear();
        } else if more {
            records.select_nth_unstable_by(limit, &compare);
            records.truncate(limit);
        }
        records.sort_unstable_by(compare);

        let mut builds = Vec::with_capacity(records.len());
        for record in records {
            let mut build = Build::default();
            self.copy_basic(record, now, waiting, &mut build);
            builds.push(build);
        }
        (builds, more)
    }

    /// Overwrites `into` with the basic views of the builds active since `since`, and of those
    /// that wait in `waiting`, ordered by name, reusing row buffers.
    pub fn fill_recent(
        &self,
        since: Timestamp,
        now: Timestamp,
        waiting: Option<WaitingCounts<'_>>,
        into: &mut Vec<Build>,
    ) {
        let mut len = 0;
        for record in self.records.values().filter(|record| {
            record.build.last_active_time >= since
                || waiting.is_some_and(|counts| find(counts.rows, record.id).is_some())
        }) {
            if len == into.len() {
                into.push(Build::default());
            }
            self.copy_basic(record, now, waiting, &mut into[len]);
            len += 1;
        }
        into.truncate(len);
        into.sort_by(|a, b| a.name.cmp(&b.name));
    }

    fn state(&self, last: Timestamp, now: Timestamp) -> BuildState {
        if now.saturating_duration_since(last) < self.config.idle_after.get() {
            BuildState::Active
        } else {
            BuildState::Idle
        }
    }

    fn copy_basic(
        &self,
        record: &Record,
        now: Timestamp,
        waiting: Option<WaitingCounts<'_>>,
        to: &mut Build,
    ) {
        let from = &record.build;
        to.name.clone_from(&from.name);
        to.principal.clone_from(&from.principal);
        to.invocation_id.clone_from(&from.invocation_id);
        to.correlated_invocations_id
            .clone_from(&from.correlated_invocations_id);
        to.tool.clone_from(&from.tool);
        to.state = self.state(from.last_active_time, now);
        to.start_time = from.start_time;
        to.last_active_time = from.last_active_time;
        to.usage.clone_from(&from.usage);
        to.unrecorded = from.unrecorded;
        to.waiting = waiting_of(waiting, record.id);
        to.mnemonics.clear();
        to.other_mnemonics = None;
        to.missed_targets.clear();
        to.slowest.clear();
        to.timeline = None;
    }
}

fn find(sample: &[BuildWaiting], id: BuildId) -> Option<&BuildWaiting> {
    let index = sample.binary_search_by_key(&id, |row| row.build).ok()?;
    Some(&sample[index])
}

/// What `id` waits on according to `counts`: its row, else nothing when the counts are complete,
/// else unknown.
fn waiting_of(counts: Option<WaitingCounts<'_>>, id: BuildId) -> Option<Waiting> {
    let counts = counts?;
    match find(counts.rows, id) {
        Some(row) => Some(Waiting {
            queued: row.queued,
            running: row.running,
        }),
        None => counts.complete.then(Waiting::default),
    }
}
