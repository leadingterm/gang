use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::io;

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::{oneshot, watch};

/// One response to a scripted GET.
#[derive(Debug)]
pub enum Reply {
    /// The key is absent.
    Missing,
    /// A body with an independently scripted declaration and chunks.
    Present {
        /// The size reported before consuming chunks.
        declared_size: u64,
        /// Chunks and their possible errors, in delivery order.
        chunks: Vec<Result<Bytes, io::ErrorKind>>,
    },
    /// The GET itself fails with this error kind.
    Fault(io::ErrorKind),
}

/// An owned scripted response body.
#[derive(Debug)]
pub struct ScriptedBody {
    declared_size: u64,
    chunks: Vec<Result<Bytes, io::ErrorKind>>,
}

impl ScriptedBody {
    /// Returns the declared size, which may differ from the actual content.
    #[must_use]
    pub fn declared_size(&self) -> u64 {
        self.declared_size
    }
}

impl IntoIterator for ScriptedBody {
    type Item = Result<Bytes, io::Error>;
    type IntoIter = std::iter::Map<
        std::vec::IntoIter<Result<Bytes, io::ErrorKind>>,
        fn(Result<Bytes, io::ErrorKind>) -> Result<Bytes, io::Error>,
    >;

    fn into_iter(self) -> Self::IntoIter {
        self.chunks
            .into_iter()
            .map(|chunk| chunk.map_err(io::Error::from))
    }
}

struct PendingGate {
    entered: watch::Sender<bool>,
    release: oneshot::Receiver<()>,
}

/// A barrier for the next GET of a key.
///
/// Releasing or dropping the gate unblocks the GET. If that GET is cancelled,
/// the gate does not report the cancellation; `entered` still observes entry.
pub struct Gate {
    entered: watch::Receiver<bool>,
    release: oneshot::Sender<()>,
}

impl Gate {
    /// Waits until the GET has incremented its call count and entered the gate.
    pub async fn entered(&self) {
        let mut entered = self.entered.clone();
        while !*entered.borrow_and_update() {
            if entered.changed().await.is_err() {
                return;
            }
        }
    }

    /// Unblocks the GET. Dropping the gate has the same effect.
    pub fn release(self) {
        let _ = self.release.send(());
    }
}

struct Entry {
    replies: VecDeque<Reply>,
    gets: usize,
    gate: Option<PendingGate>,
}

impl Entry {
    fn new() -> Self {
        Self {
            replies: VecDeque::new(),
            gets: 0,
            gate: None,
        }
    }
}

/// A thread-safe FIFO of responses and GET counts per key.
pub struct ScriptedSource<Key> {
    entries: Mutex<HashMap<Key, Entry>>,
}

impl<Key: Clone + Eq + Hash> ScriptedSource<Key> {
    /// Groups replies by key, retaining their input order.
    pub fn new(entries: impl IntoIterator<Item = (Key, Reply)>) -> Self {
        let mut grouped: HashMap<Key, Entry> = HashMap::new();
        for (key, reply) in entries {
            grouped
                .entry(key)
                .or_insert_with(Entry::new)
                .replies
                .push_back(reply);
        }
        Self {
            entries: Mutex::new(grouped),
        }
    }

    /// Gets the next reply. An exhausted or unprogrammed key returns `NotFound`.
    ///
    /// The count and FIFO reservation happen before the optional gate. Cancelling
    /// a gated GET consumes its reserved reply.
    ///
    /// # Errors
    /// Returns the scripted fault or `NotFound` when no reply was programmed.
    pub async fn get(&self, key: &Key) -> io::Result<Option<ScriptedBody>> {
        let (reply, gate) = {
            let mut entries = self.entries.lock();
            let entry = entries.entry(key.clone()).or_insert_with(Entry::new);
            entry.gets += 1;
            (entry.replies.pop_front(), entry.gate.take())
        };
        if let Some(gate) = gate {
            gate.entered.send_replace(true);
            let _ = gate.release.await;
        }
        match reply {
            Some(Reply::Missing) => Ok(None),
            Some(Reply::Present {
                declared_size,
                chunks,
            }) => Ok(Some(ScriptedBody {
                declared_size,
                chunks,
            })),
            Some(Reply::Fault(kind)) => Err(kind.into()),
            None => Err(io::ErrorKind::NotFound.into()),
        }
    }

    /// Returns the number of GETs entered for this key.
    #[must_use]
    pub fn gets(&self, key: &Key) -> usize {
        self.entries.lock().get(key).map_or(0, |entry| entry.gets)
    }

    /// Gates the next GET for `key`. Only one pending gate per key is allowed.
    ///
    /// # Panics
    /// Panics if a gate for this key is already pending and has not been dropped.
    pub fn gate_next(&self, key: Key) -> Gate {
        let (entered_sender, entered) = watch::channel(false);
        let (release, release_receiver) = oneshot::channel();
        let mut entries = self.entries.lock();
        let entry = entries.entry(key).or_insert_with(Entry::new);
        assert!(
            entry.gate.as_mut().is_none_or(|gate| !matches!(
                gate.release.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            )),
            "gate already pending for key"
        );
        entry.gate = Some(PendingGate {
            entered: entered_sender,
            release: release_receiver,
        });
        Gate { entered, release }
    }
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::time::Duration;

    use bytes::Bytes;

    use super::{Reply, ScriptedSource};

    #[tokio::test]
    async fn replies_are_fifo_and_counts_include_unprogrammed_gets() {
        let source = ScriptedSource::new([
            ("a", Reply::Missing),
            ("a", Reply::Fault(io::ErrorKind::PermissionDenied)),
            (
                "a",
                Reply::Present {
                    declared_size: 12,
                    chunks: vec![
                        Ok(Bytes::from_static(b"abc")),
                        Err(io::ErrorKind::UnexpectedEof),
                    ],
                },
            ),
        ]);
        assert_eq!(source.gets(&"a"), 0);
        assert!(source.get(&"a").await.unwrap().is_none());
        assert_eq!(
            source.get(&"a").await.unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        let body = source.get(&"a").await.unwrap().unwrap();
        assert_eq!(body.declared_size(), 12);
        let mut chunks = body.into_iter();
        assert_eq!(chunks.next().unwrap().unwrap(), Bytes::from_static(b"abc"));
        assert_eq!(
            chunks.next().unwrap().unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert!(chunks.next().is_none());
        assert_eq!(
            source.get(&"a").await.unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            source.get(&"other").await.unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(source.gets(&"a"), 4);
        assert_eq!(source.gets(&"other"), 1);
    }

    #[tokio::test]
    async fn gate_observes_count_before_release_and_drop_unblocks() {
        let source = ScriptedSource::new([("a", Reply::Missing), ("a", Reply::Missing)]);
        let gate = source.gate_next("a");
        let observer = async {
            gate.entered().await;
            assert_eq!(source.gets(&"a"), 1);
            gate.release();
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(source.get(&"a"), observer)
        })
        .await
        .unwrap();
        assert!(result.unwrap().is_none());

        let gate = source.gate_next("a");
        let observer = async {
            gate.entered().await;
            assert_eq!(source.gets(&"a"), 2);
            drop(gate);
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(source.get(&"a"), observer)
        })
        .await
        .unwrap();
        assert!(result.unwrap().is_none());
    }
}
