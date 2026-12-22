//! The replacement drain starts the audit log holds, as one leadership term knows them.
//!
//! The log owns whether a replacement cordon was audited. A term reads it once, newest first and
//! only as far back as the instances it needs, and keeps what it found. The rows written after
//! that read come from this term, which records them here as it writes them. The rows of earlier
//! terms are not strictly a fixed set: audit writes are not epoch-fenced, so a former leader's
//! write already in flight can land after this term read the log. The worst case is one
//! duplicate `drainStarted` row for an instance, never a missing one.

use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::Arc;

use gang_clock::Timestamp;
use gang_reconciler::{FleetPass, HostedSnapshot};
use gang_spi::{
    PortError, RecordedScalingEvent, ReplacementReason, ScalingEventKind, ScalingEventSeq,
    StateRepositoryPort,
};
use gang_types::{InstanceId, WorkerId};

/// Events one read of the audit log returns.
pub(crate) const AUDIT_PAGE: NonZeroUsize = NonZeroUsize::new(256).unwrap();

/// A replacing cordon with no known drain start, whose instance the provider lists and which has
/// a connected worker to name. A cordon missing either is retried each pass until it has.
#[derive(Debug)]
pub(crate) struct Unaudited {
    pub(crate) fleet: usize,
    pub(crate) instance: Arc<InstanceId>,
    pub(crate) worker: WorkerId,
    pub(crate) reason: ReplacementReason,
    pub(crate) launched_at: Timestamp,
}

/// How far the one backward read of the log has got. It survives a failed page, so the next pass
/// continues from the same cursor instead of starting over.
#[derive(Debug, Default)]
struct Scan {
    /// The `before` bound of the next page; `None` until the first page was read.
    before: Option<ScalingEventSeq>,
    /// The oldest event time read so far; `None` until the first page was read.
    reached: Option<Timestamp>,
    /// Whether the read passed the start of the log.
    exhausted: bool,
}

impl Scan {
    fn covers(&self, from: Timestamp) -> bool {
        self.exhausted || self.reached.is_some_and(|reached| reached < from)
    }
}

/// The instances with a replacement drain start, from the log and from this term's writes. An
/// instance id names one launch: providers never reuse one, so the id alone says whether the
/// launch was audited. The launch time is not part of the identity, because a provisioner may
/// restamp an instance its provider no longer describes with every pass.
#[derive(Debug, Default)]
pub(crate) struct ReplacementAudit {
    starts: HashSet<(usize, Arc<InstanceId>)>,
    scan: Scan,
    page: Vec<RecordedScalingEvent>,
}

impl ReplacementAudit {
    fn audited(&self, fleet: usize, instance: &Arc<InstanceId>) -> bool {
        self.starts.contains(&(fleet, Arc::clone(instance)))
    }

    /// Whether a drain start for `replacement`'s instance is known.
    pub(crate) fn is_audited(&self, replacement: &Unaudited) -> bool {
        self.audited(replacement.fleet, &replacement.instance)
    }

    /// Whether the scan has read as far back as the launch of `replacement`'s instance, so that a
    /// drain start for it, if the log has one, is known.
    pub(crate) fn is_covered(&self, replacement: &Unaudited) -> bool {
        self.scan.covers(replacement.launched_at)
    }

    /// Forgets the drain starts of instances that are neither listed by their fleet's provider
    /// nor cordoned, so the map follows the fleet instead of growing for the whole term.
    pub(crate) fn retain_live(&mut self, hosted: &HostedSnapshot, passes: &[FleetPass]) {
        self.starts.retain(|(fleet, instance)| {
            let listed = passes.get(*fleet).is_some_and(|pass| {
                pass.supply
                    .instances
                    .iter()
                    .any(|member| member.id == **instance)
            });
            listed || hosted.is_cordoned(*fleet, instance.as_str())
        });
    }

    /// Lists the replacing cordons of `hosted` that no known drain start covers.
    pub(crate) fn find_unaudited(
        &self,
        hosted: &HostedSnapshot,
        passes: &[FleetPass],
    ) -> Vec<Unaudited> {
        let mut unaudited = Vec::new();
        for cordon in &hosted.snapshot().cordons {
            let Some(reason) = cordon.replacing else {
                continue;
            };
            let Some(pass) = passes.get(cordon.fleet) else {
                continue;
            };
            let Some(member) = pass
                .supply
                .instances
                .iter()
                .find(|member| member.id == *cordon.instance)
            else {
                continue;
            };
            if self.audited(cordon.fleet, &cordon.instance) {
                continue;
            }
            let Some(worker) = hosted
                .workers_on(&pass.policy.name, &cordon.instance)
                .next()
            else {
                continue;
            };
            unaudited.push(Unaudited {
                fleet: cordon.fleet,
                instance: Arc::clone(&cordon.instance),
                worker: hosted.snapshot().workers[worker].id.clone(),
                reason,
                launched_at: member.launched_at,
            });
        }
        unaudited
    }

    /// How many instances have a known drain start.
    #[cfg(test)]
    pub(crate) fn known(&self) -> usize {
        self.starts.len()
    }

    /// Notes that a drain start for `instance` was written.
    pub(crate) fn wrote(&mut self, fleet: usize, instance: Arc<InstanceId>) {
        self.starts.insert((fleet, instance));
    }

    /// Reads the log back far enough to know every replacement drain start of the instances in
    /// `unaudited`: an instance's drain start cannot predate its launch, so the launch time
    /// bounds the read and never identifies a launch. A provider that stamps an instance with
    /// the time it first saw it bounds the read late; the worst case is one duplicate row in a
    /// new term. The read is one
    /// backward scan per term. A cordon whose instance launched after the point the scan reached
    /// needs no page; an older one continues the scan from its cursor. A failed page leaves the
    /// cursor and everything found in place, so the next pass resumes there.
    ///
    /// # Errors
    ///
    /// The port error of the page that failed.
    pub(crate) async fn read_back<R: StateRepositoryPort>(
        &mut self,
        repository: &R,
        passes: &[FleetPass],
        unaudited: &[Unaudited],
    ) -> Result<(), PortError> {
        let Some(from) = unaudited.iter().map(|entry| entry.launched_at).min() else {
            return Ok(());
        };
        while !self.scan.covers(from) {
            let more = repository
                .scaling_events(
                    ScalingEventSeq::default(),
                    self.scan.before,
                    AUDIT_PAGE,
                    &mut self.page,
                )
                .await?;
            self.absorb(passes);
            self.scan.exhausted = !more;
            let Some(first) = self.page.first() else {
                self.scan.exhausted = true;
                break;
            };
            self.scan.before = Some(first.seq);
            let oldest = self.page.iter().map(|recorded| recorded.event.at);
            self.scan.reached = self.scan.reached.into_iter().chain(oldest).min();
        }
        Ok(())
    }

    fn absorb(&mut self, passes: &[FleetPass]) {
        for recorded in &self.page {
            let ScalingEventKind::DrainStarted {
                worker,
                detail: Some(detail),
            } = &recorded.event.kind
            else {
                continue;
            };
            if crate::events::detail_cause(detail).is_none() {
                continue;
            }
            let Some(instance) = worker.instance() else {
                continue;
            };
            let Some(fleet) = passes
                .iter()
                .position(|pass| pass.policy.name == recorded.event.fleet)
            else {
                continue;
            };
            self.starts.insert((fleet, Arc::new(instance)));
        }
    }
}
