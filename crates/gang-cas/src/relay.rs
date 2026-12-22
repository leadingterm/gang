//! Small blobs from the controller, raced against the store.
//!
//! A directory tree is read one level at a time, each level a trip to the store (about 25 ms to
//! S3). The controller keeps small blobs in memory and answers in one in-VPC round trip, so a
//! worker with direct store access asks it first for every blob up to the size the controller
//! advertises in `Registered`. The store read starts when the controller has not answered after
//! [`RELAY_HEDGE_DELAY`], or at once when it answers with an error, a miss or the wrong bytes; the
//! first correct answer wins and the other read is dropped. Every read is therefore bounded by the
//! store read plus the hedge delay, whatever the controller does.

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use gang_clock::Clock;
use gang_spi::{BlobStream, ByteRange, ContentStore, PortError};
use gang_types::Digest;
use parking_lot::Mutex;
use tonic::transport::Channel;

use crate::codec::Compression;
use crate::remote::{RemoteCas, RemoteCasConfig};

/// How long a relayed read waits for the controller before the store read starts beside it. The
/// 90th percentile of a worker round trip to the controller in production (dispatch to
/// acceptance, 10 ms), so most relayed reads finish before any store read begins.
pub const RELAY_HEDGE_DELAY: Duration = Duration::from_millis(10);

/// The most relayed reads one worker has in flight at once; a read beyond it goes to the store at
/// once. It bounds the controller to this many concurrent relayed reads per connected worker.
pub const RELAY_MAX_IN_FLIGHT: usize = 16;

/// Which side delivered a hedged read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Route {
    /// The controller answered first with a correct blob.
    Relay,
    /// The store read answered, or the controller could not.
    Store,
}

/// Reads small blobs from the controller of the current session.
pub struct Relay {
    instance_name: String,
    clock: Arc<dyn Clock>,
    /// A connection of its own: relayed bodies must not queue behind the session's keepalives and
    /// assignments, or fill its streams and flow-control window.
    channel: Mutex<Option<Channel>>,
    /// Largest blob to ask the controller for; zero until a session advertises one.
    limit: AtomicU64,
    in_flight: AtomicUsize,
}

impl fmt::Debug for Relay {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Relay")
            .field("limit", &self.limit)
            .field("in_flight", &self.in_flight)
            .finish_non_exhaustive()
    }
}

impl Relay {
    /// A relay that asks nobody until [`Self::set_channel`] and [`Self::adopt`] are called.
    #[must_use]
    pub fn new(instance_name: String, clock: Arc<dyn Clock>) -> Self {
        Self {
            instance_name,
            clock,
            channel: Mutex::new(None),
            limit: AtomicU64::new(0),
            in_flight: AtomicUsize::new(0),
        }
    }

    /// Replaces the connection relayed reads use; `None` while the session has none.
    pub fn set_channel(&self, channel: Option<Channel>) {
        *self.channel.lock() = channel;
    }

    /// Adopts the limit the registered controller advertised; zero turns the relay off.
    pub fn adopt(&self, small_blob_max_bytes: u64) {
        self.limit.store(small_blob_max_bytes, Ordering::Release);
    }

    /// Takes one of the in-flight slots for `digest`, or `None` when the blob is empty or above the
    /// controller's limit or every slot is taken.
    pub(crate) fn slot(&self, digest: Digest) -> Option<Slot<'_>> {
        if digest.is_empty() || digest.size() > self.limit.load(Ordering::Acquire) {
            return None;
        }
        if self.in_flight.fetch_add(1, Ordering::AcqRel) >= RELAY_MAX_IN_FLIGHT {
            self.in_flight.fetch_sub(1, Ordering::AcqRel);
            return None;
        }
        Some(Slot(self))
    }

    /// Reads `digest` from the controller, hedged against `store`, the same read from the store.
    ///
    /// `store` is polled only when the hedge delay ends or the controller cannot answer. The
    /// caller holds the read's [`Slot`] for as long as the read runs.
    pub(crate) async fn read(
        &self,
        digest: Digest,
        store: impl Future<Output = Result<Option<BlobStream>, PortError>>,
    ) -> (Result<Option<BlobStream>, PortError>, Route) {
        let relayed = self.fetch(digest);
        tokio::pin!(relayed, store);
        let hedge = self.clock.sleep(RELAY_HEDGE_DELAY);
        tokio::pin!(hedge);
        let controller_first = tokio::select! {
            biased;
            answer = &mut relayed => Some(answer),
            () = &mut hedge => None,
        };
        let answer = if let Some(answer) = controller_first {
            answer
        } else {
            let raced = tokio::select! {
                biased;
                answer = &mut relayed => Ok(answer),
                answer = &mut store => Err(answer),
            };
            match raced {
                Ok(answer) => answer,
                Err(Ok(found)) => return (Ok(found), Route::Store),
                // The store failed while the controller is still answering: it may succeed.
                Err(Err(failure)) => {
                    return match relayed.await {
                        Ok(Some(stream)) => (Ok(Some(stream)), Route::Relay),
                        Ok(None) | Err(_) => (Err(failure), Route::Store),
                    };
                }
            }
        };
        match answer {
            Ok(Some(stream)) => (Ok(Some(stream)), Route::Relay),
            Ok(None) | Err(_) => (store.await, Route::Store),
        }
    }

    /// One `BatchReadBlobs` for `digest`; [`RemoteCas`] verifies the bytes against the digest.
    async fn fetch(&self, digest: Digest) -> Result<Option<BlobStream>, PortError> {
        let channel =
            self.channel.lock().clone().ok_or_else(|| {
                PortError::unavailable(std::io::Error::other("no relay connection"))
            })?;
        let config = RemoteCasConfig {
            instance_name: self.instance_name.clone(),
            // A few hundred KiB inside the VPC: compressing only costs the controller CPU.
            compression: Compression::Identity,
            max_batch_bytes: usize::try_from(self.limit.load(Ordering::Acquire))
                .unwrap_or(usize::MAX),
            ..RemoteCasConfig::default()
        };
        RemoteCas::with_config(channel, config)
            .read(digest, ByteRange::FULL)
            .await
    }
}

/// One of the [`RELAY_MAX_IN_FLIGHT`] relayed reads a worker may have in flight, returned on drop.
pub(crate) struct Slot<'a>(&'a Relay);

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.0.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    use bytes::Bytes;
    use gang_clock::TestClock;
    use gang_testkit::TestResult;

    use crate::testing::{BlobServer, BlobServerMode};
    use tokio::sync::Notify;

    use super::*;

    const LIMIT: u64 = 256 * 1024;
    const HANG_GUARD: Duration = Duration::from_secs(30);

    struct Rig {
        server: BlobServer,
        relay: Relay,
        clock: Arc<TestClock>,
        store_polled: AtomicBool,
    }

    impl Rig {
        async fn new() -> TestResult<Self> {
            let server = BlobServer::start().await?;
            let clock = Arc::new(TestClock::default());
            let relay = Relay::new(String::new(), clock.clone());
            relay.set_channel(Some(server.channel()));
            relay.adopt(LIMIT);
            Ok(Self {
                server,
                relay,
                clock,
                store_polled: AtomicBool::new(false),
            })
        }

        /// A blob the controller and the store both have.
        fn blob(&self, bytes: &[u8]) -> Digest {
            self.server.insert(Bytes::copy_from_slice(bytes))
        }

        /// The store's read of `bytes`, or of nothing: a closure to be polled at most once.
        fn store(
            &self,
            answer: Result<Option<Bytes>, &'static str>,
        ) -> impl Future<Output = Result<Option<BlobStream>, PortError>> {
            let polled = &self.store_polled;
            async move {
                polled.store(true, Ordering::SeqCst);
                answer
                    .map(|found| found.map(BlobStream::from_bytes))
                    .map_err(PortError::backend)
            }
        }

        fn store_was_polled(&self) -> bool {
            self.store_polled.load(Ordering::SeqCst)
        }

        async fn read(
            &self,
            digest: Digest,
            store: impl Future<Output = Result<Option<BlobStream>, PortError>>,
        ) -> TestResult<(Option<Bytes>, Route)> {
            let (answer, route) =
                tokio::time::timeout(HANG_GUARD, self.relay.read(digest, store)).await?;
            let bytes = match answer? {
                Some(stream) => Some(stream.collect().await?),
                None => None,
            };
            Ok((bytes, route))
        }
    }

    #[tokio::test]
    async fn a_controller_answer_wins_and_the_store_is_never_read() -> TestResult {
        let rig = Rig::new().await?;
        let digest = rig.blob(b"held by the controller");

        let (bytes, route) = rig.read(digest, rig.store(Ok(None))).await?;

        assert_eq!(bytes, Some(Bytes::from_static(b"held by the controller")));
        assert_eq!(route, Route::Relay);
        assert!(!rig.store_was_polled(), "the store read never started");
        Ok(())
    }

    #[tokio::test]
    async fn a_miss_an_error_and_wrong_bytes_start_the_store_read_at_once() -> TestResult {
        let rig = Rig::new().await?;
        let held = rig.blob(b"the right bytes");
        let absent = Digest::from_bytes(b"not on the controller");
        let answer = || Ok(Some(Bytes::from_static(b"from the store")));

        // None of these advances the clock: the store read starts without waiting for the hedge.
        let (bytes, route) = rig.read(absent, rig.store(answer())).await?;
        assert_eq!(
            (bytes, route),
            (Some(Bytes::from_static(b"from the store")), Route::Store)
        );

        rig.server.set_mode(BlobServerMode::Refuse);
        let (_, route) = rig.read(held, rig.store(answer())).await?;
        assert_eq!(route, Route::Store, "a refusing controller");

        rig.server.set_mode(BlobServerMode::Corrupt);
        let (bytes, route) = rig.read(held, rig.store(answer())).await?;
        assert_eq!(
            (bytes, route),
            (Some(Bytes::from_static(b"from the store")), Route::Store),
            "wrong bytes are never accepted"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_connection_that_is_not_there_is_read_around() -> TestResult {
        let rig = Rig::new().await?;
        let digest = rig.blob(b"small");
        rig.relay.set_channel(None);

        let (_, route) = rig
            .read(digest, rig.store(Ok(Some(Bytes::from_static(b"small")))))
            .await?;

        assert_eq!(route, Route::Store);
        Ok(())
    }

    #[tokio::test]
    async fn a_slow_controller_is_raced_by_the_store_after_the_hedge_delay() -> TestResult {
        let rig = Rig::new().await?;
        let digest = rig.blob(b"slow to arrive");
        rig.server.set_mode(BlobServerMode::Hold);

        let waiting = async {
            while rig.server.reads() == 0 {
                tokio::task::yield_now().await;
            }
            assert!(
                !rig.store_was_polled(),
                "the store waits out the hedge delay"
            );
            rig.clock.advance(RELAY_HEDGE_DELAY);
        };
        let (read, steps_done) = tokio::join!(
            rig.read(
                digest,
                rig.store(Ok(Some(Bytes::from_static(b"from the store"))))
            ),
            tokio::time::timeout(HANG_GUARD, waiting),
        );
        steps_done?;

        let (bytes, route) = read?;
        assert_eq!(
            route,
            Route::Store,
            "the store answered while the controller held its answer"
        );
        assert_eq!(bytes, Some(Bytes::from_static(b"from the store")));
        Ok(())
    }

    #[tokio::test]
    async fn a_controller_that_answers_after_the_hedge_delay_still_wins_a_slower_store()
    -> TestResult {
        let rig = Rig::new().await?;
        let digest = rig.blob(b"slow to arrive");
        rig.server.set_mode(BlobServerMode::Hold);
        let store_gate = Arc::new(Notify::new());
        let store = {
            let gate = Arc::clone(&store_gate);
            async move {
                gate.notified().await;
                Ok(Some(BlobStream::from_bytes(Bytes::from_static(
                    b"from the store",
                ))))
            }
        };

        let steps = async {
            while rig.server.reads() == 0 {
                tokio::task::yield_now().await;
            }
            rig.clock.advance(RELAY_HEDGE_DELAY);
            // The store read is running beside the controller's; the controller answers first.
            rig.server.release();
        };
        let (read, steps_done) = tokio::join!(
            rig.read(digest, store),
            tokio::time::timeout(HANG_GUARD, steps)
        );
        steps_done?;
        let (bytes, route) = read?;

        assert_eq!(
            route,
            Route::Relay,
            "on a miss the controller still wins, so its cache fills"
        );
        assert_eq!(bytes, Some(Bytes::from_static(b"slow to arrive")));
        Ok(())
    }

    #[tokio::test]
    async fn a_store_failure_waits_for_the_controller_that_is_still_answering() -> TestResult {
        let rig = Rig::new().await?;
        let digest = rig.blob(b"only the controller has it");
        rig.server.set_mode(BlobServerMode::Hold);

        let steps = async {
            while rig.server.reads() == 0 {
                tokio::task::yield_now().await;
            }
            rig.clock.advance(RELAY_HEDGE_DELAY);
            while !rig.store_was_polled() {
                tokio::task::yield_now().await;
            }
            rig.server.release();
        };
        let (read, steps_done) = tokio::join!(
            rig.read(digest, rig.store(Err("the store is unavailable"))),
            tokio::time::timeout(HANG_GUARD, steps),
        );
        steps_done?;

        assert_eq!(read?.1, Route::Relay);
        Ok(())
    }

    #[tokio::test]
    async fn only_blobs_up_to_the_advertised_limit_take_a_slot() -> TestResult {
        let rig = Rig::new().await?;
        let at_limit = Digest::from_bytes(&vec![1_u8; usize::try_from(LIMIT)?]);
        let over = Digest::from_bytes(&vec![2_u8; usize::try_from(LIMIT)? + 1]);

        assert!(
            rig.relay.slot(at_limit).is_some(),
            "a blob of exactly the limit"
        );
        assert!(rig.relay.slot(over).is_none(), "one byte over");
        assert!(rig.relay.slot(Digest::EMPTY).is_none(), "the empty blob");
        rig.relay.adopt(0);
        assert!(
            rig.relay.slot(at_limit).is_none(),
            "a controller that keeps no small blobs"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_worker_has_at_most_sixteen_relayed_reads_in_flight() -> TestResult {
        let rig = Rig::new().await?;
        let digest = Digest::from_bytes(b"small");

        let slots: Vec<_> = (0..RELAY_MAX_IN_FLIGHT)
            .filter_map(|_| rig.relay.slot(digest))
            .collect();
        assert_eq!(slots.len(), RELAY_MAX_IN_FLIGHT);
        assert!(
            rig.relay.slot(digest).is_none(),
            "no slot left: go to the store"
        );
        drop(slots);
        assert!(rig.relay.slot(digest).is_some(), "slots come back");
        Ok(())
    }
}
