use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fs;
use std::io;
use std::os::fd::AsRawFd as _;
use std::path::PathBuf;

use rustix::fs::{Dir, Mode, OFlags};
use tokio::sync::mpsc;
use tracing::Event;
use tracing::field::{Field, Visit};
use tracing_subscriber::Layer;
use tracing_subscriber::layer::Context;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Resources {
    pub(crate) leases_outstanding: u64,
    pub(crate) resident_pins: u64,
    pub(crate) attempt_promised_bytes: u64,
    pub(crate) attempt_owned_bytes: u64,
    pub(crate) store_promised_bytes: u64,
    pub(crate) store_owned_bytes: u64,
}

impl Resources {
    pub(crate) fn assert_released(self, baseline: Self) {
        assert_eq!(self, baseline, "VFS resources did not return to baseline");
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Snapshot {
    pub(crate) resources: Resources,
    pub(crate) descriptors: usize,
}

pub(crate) fn descriptor_count(pid: u32) -> std::io::Result<usize> {
    std::fs::read_dir(format!("/proc/{pid}/fd"))?
        .try_fold(0, |count, entry| entry.map(|_| count + 1))
}

pub(crate) struct DescriptorSnapshot(BTreeSet<(i32, PathBuf)>);

impl DescriptorSnapshot {
    pub(crate) fn capture() -> io::Result<Self> {
        let directory = rustix::fs::open(
            "/proc/self/fd",
            OFlags::RDONLY | OFlags::CLOEXEC,
            Mode::empty(),
        )?;
        let mut entries = Dir::new(directory)?;
        let observer = entries.fd()?.as_raw_fd();
        let mut descriptors = BTreeSet::new();
        for entry in &mut entries {
            let entry = entry?;
            let Ok(name) = entry.file_name().to_str() else {
                continue;
            };
            let Ok(number) = name.parse::<i32>() else {
                continue;
            };
            if number == observer {
                continue;
            }
            match fs::read_link(format!("/proc/self/fd/{number}")) {
                Ok(target) => {
                    descriptors.insert((number, target));
                }
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        Ok(Self(descriptors))
    }

    pub(crate) fn assert_no_new(&self, baseline: &Self) {
        let unexpected: Vec<_> = self.0.difference(&baseline.0).collect();
        assert!(
            unexpected.is_empty(),
            "worker retained new descriptors: {unexpected:?}"
        );
    }

    pub(crate) fn log_closed(&self, baseline: &Self) {
        let closed: Vec<_> = baseline.0.difference(&self.0).collect();
        eprintln!("vfs-vm: descriptors closed during warm run: {closed:?}");
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Start,
    Settled,
}

enum ResourceRecord {
    Start(io::Result<Snapshot>),
    Settled(String, Resources),
}

pub(crate) struct ResourceEvents {
    snapshots: mpsc::UnboundedReceiver<ResourceRecord>,
    cleanup: mpsc::UnboundedReceiver<(String, bool)>,
    cleaned: BTreeMap<String, bool>,
}

impl ResourceEvents {
    pub(crate) async fn startup(&mut self) -> io::Result<Snapshot> {
        let Some(ResourceRecord::Start(snapshot)) = self.snapshots.recv().await else {
            return Err(io::Error::other("missing VFS startup snapshot"));
        };
        snapshot
    }

    async fn settled(&mut self) -> io::Result<Resources> {
        let Some(ResourceRecord::Settled(attempt, resources)) = self.snapshots.recv().await else {
            return Err(io::Error::other("missing VFS settlement snapshot"));
        };
        let removed = loop {
            if let Some(removed) = self.cleaned.remove(&attempt) {
                break removed;
            }
            let (completed, removed) = self.cleanup.recv().await.ok_or_else(|| {
                io::Error::other(format!("missing graveyard cleanup for {attempt}"))
            })?;
            if completed == attempt {
                break removed;
            }
            self.cleaned.insert(completed, removed);
        };
        if !removed {
            return Err(io::Error::other(format!(
                "failed to remove retired attempt {attempt}"
            )));
        }
        Ok(resources)
    }
}

pub(crate) async fn after_overlap(
    events: &mut ResourceEvents,
    startup: Resources,
) -> std::io::Result<()> {
    let samples = [events.settled().await?, events.settled().await?];
    if samples.contains(&startup) {
        Ok(())
    } else {
        Err(std::io::Error::other(format!(
            "overlapping attempts did not return to {startup:?}: {samples:?}"
        )))
    }
}

pub(crate) struct ResourceProof<'a> {
    pub(crate) events: &'a mut ResourceEvents,
    pub(crate) baseline: Resources,
}

impl ResourceProof<'_> {
    pub(crate) async fn settled(&mut self) -> std::io::Result<()> {
        self.events.settled().await?.assert_released(self.baseline);
        Ok(())
    }
}

#[derive(Default)]
struct ResourceEvent {
    phase: Option<Phase>,
    attempt: Option<String>,
    removed: Option<bool>,
    leases_outstanding: Option<u64>,
    resident_pins: Option<u64>,
    attempt_promised_bytes: Option<u64>,
    attempt_owned_bytes: Option<u64>,
    store_promised_bytes: Option<u64>,
    store_owned_bytes: Option<u64>,
}

impl ResourceEvent {
    fn into_record(self) -> Option<(Phase, Resources)> {
        Some((
            self.phase?,
            Resources {
                leases_outstanding: self.leases_outstanding?,
                resident_pins: self.resident_pins?,
                attempt_promised_bytes: self.attempt_promised_bytes?,
                attempt_owned_bytes: self.attempt_owned_bytes?,
                store_promised_bytes: self.store_promised_bytes?,
                store_owned_bytes: self.store_owned_bytes?,
            },
        ))
    }
}

impl Visit for ResourceEvent {
    fn record_debug(&mut self, _field: &Field, _value: &dyn fmt::Debug) {}

    fn record_str(&mut self, field: &Field, value: &str) {
        match field.name() {
            "phase" => {
                self.phase = match value {
                    "start" => Some(Phase::Start),
                    "settled" => Some(Phase::Settled),
                    _ => None,
                }
            }
            "attempt" => self.attempt = Some(value.to_owned()),
            _ => {}
        }
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        if field.name() == "removed" {
            self.removed = Some(value);
        }
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        match field.name() {
            "leases_outstanding" => self.leases_outstanding = Some(value),
            "resident_pins" => self.resident_pins = Some(value),
            "attempt_promised_bytes" => self.attempt_promised_bytes = Some(value),
            "attempt_owned_bytes" => self.attempt_owned_bytes = Some(value),
            "store_promised_bytes" => self.store_promised_bytes = Some(value),
            "store_owned_bytes" => self.store_owned_bytes = Some(value),
            _ => {}
        }
    }
}

struct ResourceLayer {
    snapshots: mpsc::UnboundedSender<ResourceRecord>,
    cleanup: mpsc::UnboundedSender<(String, bool)>,
}

impl<S: tracing::Subscriber> Layer<S> for ResourceLayer {
    fn on_event(&self, event: &Event<'_>, _context: Context<'_, S>) {
        let target = event.metadata().target();
        if !matches!(
            target,
            "gang_engine::vfs_resources" | "gang_engine::graveyard"
        ) {
            return;
        }
        let mut resource_event = ResourceEvent::default();
        event.record(&mut resource_event);
        let attempt = resource_event.attempt.take();
        if target == "gang_engine::graveyard" {
            if let (Some(attempt), Some(removed)) = (attempt, resource_event.removed) {
                let _ = self.cleanup.send((attempt, removed));
            }
            return;
        }
        match resource_event.into_record() {
            Some((Phase::Start, resources)) => {
                let snapshot = DescriptorSnapshot::capture().map(|snapshot| Snapshot {
                    resources,
                    descriptors: snapshot.0.len(),
                });
                let _ = self.snapshots.send(ResourceRecord::Start(snapshot));
            }
            Some((Phase::Settled, resources)) => {
                if let Some(attempt) = attempt {
                    let _ = self
                        .snapshots
                        .send(ResourceRecord::Settled(attempt, resources));
                }
            }
            None => {}
        }
    }
}

pub(crate) fn capture() -> (
    impl Layer<tracing_subscriber::Registry> + Send + Sync,
    ResourceEvents,
) {
    let (snapshot_tx, snapshots) = mpsc::unbounded_channel();
    let (cleanup_tx, cleanup) = mpsc::unbounded_channel();
    (
        ResourceLayer {
            snapshots: snapshot_tx,
            cleanup: cleanup_tx,
        },
        ResourceEvents {
            snapshots,
            cleanup,
            cleaned: BTreeMap::new(),
        },
    )
}

#[cfg(test)]
mod tests {
    use std::task::Poll;

    use futures::poll;

    use super::*;

    #[tokio::test]
    async fn settlement_waits_for_its_own_unlink() -> gang_testkit::TestResult {
        let (snapshot_tx, snapshots) = mpsc::unbounded_channel();
        let (cleanup_tx, cleanup) = mpsc::unbounded_channel();
        let mut events = ResourceEvents {
            snapshots,
            cleanup,
            cleaned: BTreeMap::new(),
        };
        let baseline = Resources::default();
        snapshot_tx
            .send(ResourceRecord::Settled("first".into(), baseline))
            .unwrap();
        snapshot_tx
            .send(ResourceRecord::Settled("second".into(), baseline))
            .unwrap();
        cleanup_tx.send(("second".into(), true))?;

        {
            let mut first = std::pin::pin!(events.settled());
            assert!(poll!(first.as_mut()).is_pending());
            cleanup_tx.send(("first".into(), true))?;
            assert!(
                matches!(poll!(first.as_mut()), Poll::Ready(Ok(resources)) if resources == baseline)
            );
        }
        assert_eq!(events.settled().await?, baseline);
        Ok(())
    }
}
