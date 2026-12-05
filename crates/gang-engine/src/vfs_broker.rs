//! Worker-side authorization and lifetime management for VFS content leases.

use std::borrow::Borrow;
use std::collections::HashSet;
use std::fmt;
use std::io;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use futures::StreamExt as _;
use futures::stream::FuturesUnordered;
use gang_cas::{DiskCas, Tiered};
use gang_clock::{Clock, Timestamp};
use gang_config::WorkerVfsConfig;
use gang_spi::{ContentStore, PortError, Rejection};
use gang_types::{Digest, NonZeroDuration};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use vfs_mount::ContentLease as _;
use vfs_store::FileLease;

use crate::vfs_capacity::{LeaseSlice, LeaseSlots};
use crate::vfs_message::Message;
use crate::vfs_retirement::{Retirements, StuckHelper};
use crate::vfs_socket::PacketSocket;

#[derive(Debug)]
pub(crate) enum LeaseFailure {
    Budget,
    Backing { digest: Digest, cause: PortError },
}

#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct DemandStats {
    pub(crate) read_bytes: u64,
    pub(crate) demand_nodes: u64,
    pub(crate) executable_acquisitions: u64,
    pub(crate) shed_requests: u64,
}

pub(crate) struct TransferControls<K> {
    pub(crate) attempt: AttemptLeases,
    pub(crate) clock: K,
    pub(crate) deadline: Timestamp,
    pub(crate) failure: Arc<OnceLock<LeaseFailure>>,
}

pub(crate) struct LeaseTransfers {
    downloads: Semaphore,
    slots: LeaseSlots,
    caller_tasks: NonZeroUsize,
    outstanding: AtomicU64,
    lease_attempts: NonZeroU32,
    lease_retry_base: NonZeroDuration,
    lease_timeout: NonZeroDuration,
    pub(crate) retirements: Arc<Retirements>,
    pub(crate) reap_grace: Duration,
    pub(crate) reap_poll: Duration,
}

impl LeaseTransfers {
    pub(crate) fn new(
        concurrency: usize,
        slots: LeaseSlots,
        config: &WorkerVfsConfig,
        caller_tasks: NonZeroUsize,
        reaping: ReapPolicy,
    ) -> Self {
        let capacity = slots.max_inflight();
        Self {
            downloads: Semaphore::const_new(concurrency),
            slots,
            caller_tasks,
            outstanding: AtomicU64::new(0),
            lease_attempts: config.lease_attempts,
            lease_retry_base: config.lease_retry_base,
            lease_timeout: config.lease_timeout,
            retirements: Arc::new(Retirements::new(
                reaping.clock,
                config.helper_reap_timeout.get(),
                capacity,
            )),
            reap_grace: reaping.grace,
            reap_poll: reaping.poll,
        }
    }

    pub(crate) const fn max_inflight(&self) -> u32 {
        self.slots.max_inflight()
    }

    pub(crate) fn admit(self: &Arc<Self>) -> Option<AttemptLeases> {
        let slice = self.slots.admit();
        tracing::debug!(target: "gang_engine::vfs_diagnostics", admitted = slice.is_some(), slots = self.max_inflight(), outstanding = self.outstanding(), downloads_free = self.downloads.available_permits(), "VFS admission");
        Some(AttemptLeases {
            slice: Arc::new(slice?),
            transfers: Arc::clone(self),
        })
    }

    pub(crate) fn outstanding(&self) -> u64 {
        self.outstanding.load(Ordering::Relaxed)
    }

    fn track(&self, file: FileLease) -> TrackedLease<'_> {
        self.outstanding.fetch_add(1, Ordering::Relaxed);
        TrackedLease {
            file,
            _count: LeaseCount(&self.outstanding),
        }
    }
}

pub(crate) struct ReapPolicy {
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) grace: Duration,
    pub(crate) poll: Duration,
}

#[cfg(test)]
impl Default for ReapPolicy {
    fn default() -> Self {
        Self {
            clock: Arc::new(gang_clock::SystemClock::new()),
            grace: Duration::from_millis(150),
            poll: Duration::from_millis(10),
        }
    }
}

#[derive(Clone)]
pub(crate) struct AttemptLeases {
    transfers: Arc<LeaseTransfers>,
    slice: Arc<LeaseSlice>,
}

impl AttemptLeases {
    pub(crate) fn caller_tasks(&self) -> NonZeroUsize {
        self.transfers.caller_tasks
    }

    pub(crate) fn detach_helper(
        &self,
        helper: StuckHelper,
        wait: impl Future<Output = ()> + Send + 'static,
    ) -> tokio::task::JoinHandle<()> {
        self.transfers
            .retirements
            .detach(Arc::clone(&self.slice), helper, wait)
    }

    pub(crate) fn clock(&self) -> Arc<dyn Clock> {
        self.transfers.retirements.clock()
    }

    pub(crate) fn reap_grace(&self) -> Duration {
        self.transfers.reap_grace
    }

    pub(crate) fn reap_poll(&self) -> Duration {
        self.transfers.reap_poll
    }
}

struct TrackedLease<'a> {
    file: FileLease,
    _count: LeaseCount<'a>,
}

struct LeaseCount<'a>(&'a AtomicU64);

impl Drop for LeaseCount<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

pub(crate) async fn serve_leases<F, S, K>(
    port: PacketSocket,
    tiered: Tiered<F, S>,
    authorized: HashSet<(Digest, bool)>,
    finish: CancellationToken,
    stop: CancellationToken,
    controls: TransferControls<K>,
) -> io::Result<DemandStats>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
    K: Clock,
{
    tracing::debug!(target: "gang_engine::vfs_diagnostics", deadline = ?controls.deadline, "VFS broker running");
    let result = async {
        let mut jobs = FuturesUnordered::new();
        let mut finishing = false;
        let mut stats = None;
        loop {
            if let Some(stats) = stats && jobs.is_empty() {
                return Ok(stats);
            }
            tokio::select! {
                biased;
                () = stop.cancelled() => return Err(io::Error::new(io::ErrorKind::Interrupted, "VFS broker stopped")),
                () = finish.cancelled(), if !finishing => {
                    tokio::select! {
                        () = stop.cancelled() => return Err(io::Error::new(io::ErrorKind::Interrupted, "VFS broker stopped")),
                        result = Message::Finish.send(&port, None) => result?,
                    }
                    finishing = true;
                }
                result = jobs.next(), if !jobs.is_empty() => {
                    if let Some(result) = result { result?; }
                }
                packet = port.recv(), if stats.is_none() => {
                    let packet = packet?.ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "VFS peer closed"))?;
                    match Message::receive(packet)? {
                        (Message::Acquire { digest, executable }, Some(fd)) => {
                            let Some(permit) = controls.attempt.slice.try_acquire() else {
                                let _ = controls.failure.set(LeaseFailure::Budget);
                                return Err(io::Error::other("attempt VFS lease budget exhausted"));
                            };
                            let socket = PacketSocket::new(fd)?;
                            let job = lease_job(socket, &tiered, digest, executable,
                                authorized.contains(&(digest, executable)), &controls);
                            jobs.push(async move {
                                let _permit = permit;
                                job.await
                            });
                        }
                        (Message::Finished { read_bytes, demand_nodes, executable_acquisitions, shed_requests }, None) if finishing => {
                            stats = Some(DemandStats { read_bytes, demand_nodes, executable_acquisitions, shed_requests });
                        }
                        (Message::Fault { phase, errno }, None) => {
                            return Err(io::Error::other(format!("VFS peer fault in {phase:?}: errno {errno}")));
                        }
                        _ => return Err(io::Error::new(io::ErrorKind::InvalidData, "unexpected VFS message")),
                    }
                }
            }
        }
    }.await;
    drop(port);
    tracing::debug!(target: "gang_engine::vfs_diagnostics", ?result, outstanding = controls.attempt.transfers.outstanding(), "VFS broker draining its scope");
    tiered.drain_attempt().await;
    tracing::debug!(target: "gang_engine::vfs_diagnostics", outstanding = controls.attempt.transfers.outstanding(), "VFS broker drained");
    result
}

async fn lease_job<F, S, K>(
    socket: PacketSocket,
    tiered: &Tiered<F, S>,
    digest: Digest,
    executable: bool,
    authorized: bool,
    controls: &TransferControls<K>,
) -> io::Result<()>
where
    F: Borrow<DiskCas> + fmt::Debug + Send + Sync + 'static,
    S: ContentStore,
    K: Clock,
{
    tracing::debug!(target: "gang_engine::vfs_diagnostics", %digest, authorized, executable, "VFS lease requested");
    if !authorized {
        let _ = controls.failure.set(LeaseFailure::Backing {
            digest,
            cause: PortError::refused(Rejection::PolicyDenied),
        });
        return reply(&socket, Message::Denied).await;
    }
    let transfers = &controls.attempt.transfers;
    let budget = controls
        .deadline
        .saturating_duration_since(controls.clock.wall())
        .min(transfers.lease_timeout.get());
    if budget.is_zero() {
        let _ = controls.failure.set(LeaseFailure::Backing {
            digest,
            cause: PortError::unavailable("VFS acquisition deadline exceeded"),
        });
        return reply(&socket, Message::Backing).await;
    }
    let acquire = async {
        let _permit = transfers
            .downloads
            .acquire()
            .await
            .map_err(|_| PortError::backend("download semaphore closed"))?;
        let max_attempts = transfers.lease_attempts.get();
        for attempt in 0..max_attempts {
            match tiered.acquire_lease(digest, executable).await {
                Err(PortError::Unavailable(_)) if attempt + 1 < max_attempts => {
                    controls
                        .clock
                        .sleep(retry_delay(transfers.lease_retry_base, attempt)?)
                        .await;
                }
                result => return result,
            }
        }
        Err(PortError::unavailable("VFS acquisition attempts exhausted"))
    };
    let timed = controls.clock.timeout(budget, acquire);
    let lease = tokio::select! {
        biased;
        closed = endpoint_closed(&socket) => return closed,
        result = timed => match result.unwrap_or_else(|_| {
            Err(PortError::unavailable("VFS acquisition deadline exceeded"))
        }) {
            Ok(lease) => controls.attempt.transfers.track(lease),
            Err(cause) => {
                let _ = controls.failure.set(LeaseFailure::Backing { digest, cause });
                return reply(&socket, Message::Backing).await;
            }
        },
    };
    tokio::select! {
        biased;
        closed = endpoint_closed(&socket) => return closed,
        result = Message::Lease.send(&socket, Some(lease.file.fd())) => {
            match result {
                Ok(()) => {},
                Err(error) if peer_closed(&error) => return Ok(()),
                Err(error) => return Err(error),
            }
        }
    }
    let result = endpoint_closed(&socket).await;
    drop(lease);
    tracing::debug!(target: "gang_engine::vfs_diagnostics", %digest, outstanding = controls.attempt.transfers.outstanding(), "VFS lease released");
    result
}

fn retry_delay(configured_base: NonZeroDuration, attempt: u32) -> Result<Duration, PortError> {
    let mut random = [0_u8; 8];
    getrandom::fill(&mut random).map_err(|error| PortError::backend(error.to_string()))?;
    let multiplier = 1_u64.checked_shl(attempt).unwrap_or(u64::MAX);
    let base = configured_base.as_millis().saturating_mul(multiplier);
    let jitter = u64::from_le_bytes(random) % base.saturating_add(1);
    Ok(Duration::from_millis(base.saturating_add(jitter)))
}

async fn endpoint_closed(socket: &PacketSocket) -> io::Result<()> {
    match socket.recv().await {
        Ok(None) => Ok(()),
        Ok(Some(_)) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unexpected lease endpoint packet",
        )),
        Err(error) if peer_closed(&error) => Ok(()),
        Err(error) => Err(error),
    }
}

async fn reply(socket: &PacketSocket, message: Message) -> io::Result<()> {
    tokio::select! {
        biased;
        closed = endpoint_closed(socket) => closed,
        result = message.send(socket, None) => match result {
            Err(error) if peer_closed(&error) => Ok(()),
            result => result,
        },
    }
}

fn peer_closed(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset | io::ErrorKind::NotConnected
    )
}

#[cfg(test)]
mod tests {
    use std::os::fd::AsFd as _;
    use std::sync::atomic::AtomicBool;

    use bytes::Bytes;
    use gang_cas::{LiveScratchUsage, ScratchLedger};
    use gang_clock::{Sleep, TestClock, Tick};
    use gang_spi::{BlobStream, ByteRange, EngineStore};
    use gang_testkit::{MemoryContentStore, TestResult};
    use gang_types::WorkerLifetime;
    use tokio::sync::Notify;

    use super::*;

    fn one_lease_with(config: &WorkerVfsConfig) -> Result<LeaseTransfers, crate::LeaseBudgetError> {
        let slots = LeaseSlots::new(Some(72), config, 1_000, WorkerLifetime::LongLived)?;
        Ok(LeaseTransfers::new(
            1,
            slots,
            config,
            NonZeroUsize::MIN,
            ReapPolicy::default(),
        ))
    }

    fn one_lease() -> Result<LeaseTransfers, crate::LeaseBudgetError> {
        one_lease_with(&WorkerVfsConfig {
            guaranteed_leases: NonZeroUsize::MIN,
            ..WorkerVfsConfig::default()
        })
    }

    #[derive(Default)]
    struct RetryClock {
        time: TestClock,
        backoff: Notify,
    }

    impl Clock for RetryClock {
        fn wall(&self) -> Timestamp {
            self.time.wall()
        }

        fn monotonic(&self) -> Tick {
            self.time.monotonic()
        }

        fn sleep_until(&self, deadline: Tick) -> Sleep {
            let sleep = self.time.sleep_until(deadline);
            if deadline.saturating_duration_since(self.monotonic()) <= Duration::from_millis(2) {
                self.backoff.notify_one();
            }
            sleep
        }
    }

    #[derive(Debug, Default)]
    struct StalledRetry {
        failed_first_read: AtomicBool,
        retry_started: Arc<Notify>,
    }

    impl ContentStore for StalledRetry {
        async fn find_missing(
            &self,
            _: &[Digest],
            missing: &mut Vec<Digest>,
        ) -> Result<(), PortError> {
            missing.clear();
            Ok(())
        }

        async fn read(&self, _: Digest, _: ByteRange) -> Result<Option<BlobStream>, PortError> {
            if !self.failed_first_read.swap(true, Ordering::Relaxed) {
                return Err(PortError::unavailable("transient upstream failure"));
            }
            self.retry_started.notify_one();
            std::future::pending().await
        }

        async fn write(&self, _: Digest, _: BlobStream) -> Result<(), PortError> {
            Err(PortError::backend("read-only test store"))
        }

        fn usage(&self) -> Option<EngineStore> {
            None
        }
    }

    #[tokio::test]
    async fn stalled_retry_replies_before_the_action_deadline() -> TestResult {
        tokio::time::timeout(Duration::from_secs(5), async {
            let root = tempfile::tempdir()?;
            let ledger = ScratchLedger::new(root.path().to_owned());
            let disk = DiskCas::open(root.path(), 0, ledger.clone()).await?;
            let slow = StalledRetry::default();
            let retry_started = Arc::clone(&slow.retry_started);
            let reservation = ledger.try_admit(0).unwrap();
            let baseline = ledger.live_usage();
            let tiered = Tiered::new(disk, slow).for_attempt(reservation.quota());
            let digest = Digest::from_bytes(b"stalled verified backing");
            let config = WorkerVfsConfig {
                guaranteed_leases: NonZeroUsize::MIN,
                lease_retry_base: NonZeroDuration::from_millis(1),
                lease_timeout: NonZeroDuration::from_secs(7),
                ..WorkerVfsConfig::default()
            };
            let transfers = Arc::new(one_lease_with(&config)?);
            let (broker, client) = PacketSocket::pair()?;
            let client = PacketSocket::new(client)?;
            let clock = Arc::new(RetryClock::default());
            let action_deadline = clock.wall() + Duration::from_hours(1);
            let failure = Arc::new(OnceLock::new());
            let task = tokio::spawn(serve_leases(
                PacketSocket::new(broker)?,
                tiered,
                HashSet::from([(digest, false)]),
                CancellationToken::new(),
                CancellationToken::new(),
                TransferControls {
                    attempt: transfers.admit().unwrap(),
                    clock: Arc::clone(&clock),
                    deadline: action_deadline,
                    failure: Arc::clone(&failure),
                },
            ));
            let reply = acquire(&client, digest).await?;
            clock.backoff.notified().await;
            let backoff = Duration::from_millis(2);
            clock.time.advance(backoff);
            retry_started.notified().await;
            let remaining = config
                .lease_timeout
                .get()
                .checked_sub(backoff)
                .expect("lease timeout exceeds backoff");
            clock.time.advance(remaining);
            let (message, fd) = Message::receive(reply.recv().await?.ok_or("missing reply")?)?;
            assert_eq!(message, Message::Backing);
            assert!(fd.is_none());
            assert!(clock.wall() < action_deadline);
            assert!(matches!(
                failure.get(),
                Some(LeaseFailure::Backing {
                    digest: failed,
                    cause: PortError::Unavailable(_),
                }) if *failed == digest
            ));
            drop(reply);
            drop(client);
            assert_eq!(
                task.await?.unwrap_err().kind(),
                io::ErrorKind::UnexpectedEof
            );
            assert_eq!(transfers.downloads.available_permits(), 1);
            assert_eq!(transfers.outstanding(), 0);
            assert_eq!(ledger.live_usage(), baseline);
            Ok(())
        })
        .await?
    }

    #[tokio::test]
    async fn peer_close_releases_outstanding_verified_lease() -> TestResult {
        tokio::time::timeout(Duration::from_secs(5), async {
            let root = tempfile::tempdir()?;
            let ledger = ScratchLedger::new(root.path().to_owned());
            let disk = DiskCas::open(root.path(), 0, ledger.clone()).await?;
            let slow = MemoryContentStore::new();
            let digest = slow.insert(Bytes::from_static(b"verified backing"));
            let reservation = ledger.try_admit(0).unwrap();
            let baseline = ledger.live_usage();
            let tiered = Tiered::new(disk, slow).for_attempt(reservation.quota());
            let (broker, client) = PacketSocket::pair()?;
            let client = PacketSocket::new(client)?;
            let (reply, peer) = PacketSocket::pair()?;
            let reply = PacketSocket::new(reply)?;
            let transfers = Arc::new(one_lease()?);
            let broker = serve_leases(
                PacketSocket::new(broker)?,
                tiered,
                HashSet::from([(digest, false)]),
                CancellationToken::new(),
                CancellationToken::new(),
                TransferControls {
                    attempt: transfers.admit().unwrap(),
                    clock: TestClock::default(),
                    deadline: TestClock::default().wall() + Duration::from_secs(5),
                    failure: Arc::new(OnceLock::new()),
                },
            );
            let caller = async {
                Message::Acquire {
                    digest,
                    executable: false,
                }
                .send(&client, Some(peer.as_fd()))
                .await?;
                drop(peer);
                let (message, fd) = Message::receive(reply.recv().await?.ok_or("missing lease")?)?;
                assert_eq!(message, Message::Lease);
                assert!(fd.is_some());
                assert_eq!(
                    ledger.live_usage(),
                    LiveScratchUsage {
                        store_owned: digest.size(),
                        ..baseline
                    },
                );
                assert_eq!(transfers.outstanding(), 1);
                drop(client);
                Ok::<_, Box<dyn std::error::Error>>(())
            };
            let (result, caller_result) = tokio::join!(broker, caller);
            caller_result?;
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
            assert_eq!(ledger.live_usage(), baseline);
            assert_eq!(transfers.outstanding(), 0);
            drop(reply);
            Ok(())
        })
        .await?
    }

    async fn acquire(client: &PacketSocket, digest: Digest) -> io::Result<PacketSocket> {
        let (reply, peer) = PacketSocket::pair()?;
        let reply = PacketSocket::new(reply)?;
        Message::Acquire {
            digest,
            executable: false,
        }
        .send(client, Some(peer.as_fd()))
        .await?;
        drop(peer);
        Ok(reply)
    }

    #[tokio::test]
    async fn exhausted_broker_releases_its_scope() -> TestResult {
        tokio::time::timeout(Duration::from_secs(5), async {
            let root = tempfile::tempdir()?;
            let ledger = ScratchLedger::new(root.path().to_owned());
            let disk = DiskCas::open(root.path(), 0, ledger.clone()).await?;
            let slow = MemoryContentStore::new();
            let digest = slow.insert(Bytes::from_static(b"shared lease capacity"));
            let tiered = Tiered::new(disk, slow);
            let reservation = ledger.try_admit(0).unwrap();
            let baseline = ledger.live_usage();
            let live = LiveScratchUsage {
                store_owned: digest.size(),
                ..baseline
            };
            let transfers = Arc::new(one_lease()?);
            let start = || -> io::Result<_> {
                let (broker, client) = PacketSocket::pair()?;
                let failure = Arc::new(OnceLock::new());
                let task = tokio::spawn(serve_leases(
                    PacketSocket::new(broker)?,
                    tiered.for_attempt(reservation.quota()),
                    HashSet::from([(digest, false)]),
                    CancellationToken::new(),
                    CancellationToken::new(),
                    TransferControls {
                        attempt: transfers.admit().unwrap(),
                        clock: TestClock::default(),
                        deadline: TestClock::default().wall() + Duration::from_secs(5),
                        failure: Arc::clone(&failure),
                    },
                ));
                Ok((PacketSocket::new(client)?, task, failure))
            };

            let (client1, task1, failure) = start()?;
            let reply1 = acquire(&client1, digest).await?;
            let (message, fd1) = Message::receive(reply1.recv().await?.ok_or("missing lease")?)?;
            assert_eq!(message, Message::Lease);
            assert!(fd1.is_some());
            assert_eq!(transfers.outstanding(), 1);
            assert_eq!(ledger.live_usage(), live);

            let reply2 = acquire(&client1, digest).await?;
            assert!(reply2.recv().await?.is_none());
            assert!(client1.recv().await?.is_none());
            assert!(task1.await?.is_err());
            assert!(matches!(failure.get(), Some(LeaseFailure::Budget)));

            drop(fd1);
            drop(reply1);
            drop(client1);
            assert_eq!(transfers.outstanding(), 0);
            assert_eq!(ledger.live_usage(), baseline);

            let (client3, task3, _) = start()?;
            let reply3 = acquire(&client3, digest).await?;
            let (message, fd3) = Message::receive(reply3.recv().await?.ok_or("missing lease")?)?;
            assert_eq!(message, Message::Lease);
            assert!(fd3.is_some());
            assert_eq!(transfers.outstanding(), 1);
            assert_eq!(ledger.live_usage(), live);
            drop(fd3);
            drop(reply3);
            drop(client3);
            assert_eq!(
                task3.await?.unwrap_err().kind(),
                io::ErrorKind::UnexpectedEof
            );
            assert_eq!(transfers.outstanding(), 0);
            assert_eq!(ledger.live_usage(), baseline);
            Ok(())
        })
        .await?
    }
}
