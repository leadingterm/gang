//! Runs the store contract against a real scratch directory and scripted upstream.

use std::fs::File;
use std::io;
use std::os::unix::fs::{FileExt as _, MetadataExt as _, PermissionsExt as _};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::{poll, stream};
use tokio::sync::{Mutex, oneshot};
use vfs_mount::{ContentLease as _, ViewError};
use vfs_store::{
    Capacity, DirectoryCache, DirectoryError, FileLease, FilePolicy, GroupId, IndexKey, ObjectKey,
    ObjectPath, ObjectSource, ObjectStream, ObjectVerifier, PartitionLayout, Quota, QuotaCharge,
    Store, StoreError, UnixMode, WorkScope,
};
use vfs_testkit::{QuotaLedger, Reply, ScriptedSource};
use vfs_view::{Directory, Entry, EntryKind, MountGeneration, NodeIds};

const DEADLINE: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Key {
    name: &'static str,
    bytes: &'static [u8],
}

impl IndexKey for Key {
    fn shard_byte(&self) -> u8 {
        self.name.as_bytes()[0]
    }
}

impl ObjectKey for Key {
    type Verifier = Verifier;

    fn byte_len(&self) -> u64 {
        self.bytes.len() as u64
    }

    fn verifier(&self) -> Verifier {
        let gate = if *self == WARM {
            WARM_VERIFICATION.blocking_lock().take()
        } else {
            None
        };
        Verifier(Some(self.bytes), gate)
    }
}

struct VerificationGate {
    started: oneshot::Sender<()>,
    resume: oneshot::Receiver<()>,
}

static WARM_VERIFICATION: Mutex<Option<VerificationGate>> = Mutex::const_new(None);

struct Verifier(Option<&'static [u8]>, Option<VerificationGate>);

impl ObjectVerifier for Verifier {
    fn update(&mut self, bytes: &[u8]) {
        if let Some(gate) = self.1.take() {
            let _ = gate.started.send(());
            let _ = gate.resume.blocking_recv();
        }
        self.0 = self.0.and_then(|remaining| remaining.strip_prefix(bytes));
    }

    fn matches(self) -> bool {
        self.0 == Some(b"")
    }
}

struct Layout;

impl PartitionLayout for Layout {
    type Key = Key;

    fn object_path(&self, key: &Key) -> io::Result<ObjectPath> {
        ObjectPath::new("shard".into(), key.name.into())
    }

    fn parse_object(&self, shard: &str, file: &str, _: u64) -> Option<Key> {
        if shard != "shard" {
            return None;
        }
        [FIRST, SECOND, CACHED, INPUT, LAZY, WARM]
            .into_iter()
            .find(|key| key.name == file)
    }

    fn file_policy(&self, _: &Key) -> FilePolicy {
        FilePolicy {
            mode: UnixMode::READ_USER,
            timestamp: None,
        }
    }

    fn directory_mode(&self) -> UnixMode {
        UnixMode::DIR_USER
    }

    fn group(&self) -> Option<GroupId> {
        None
    }
}

#[derive(Clone)]
struct Source(std::sync::Arc<ScriptedSource<Key>>);

impl ObjectSource<Key> for Source {
    type Failure = io::Error;

    async fn read(&self, key: &Key) -> io::Result<Option<ObjectStream<Self::Failure>>> {
        Ok(self
            .0
            .get(key)
            .await?
            .map(|reply| ObjectStream::new(reply.declared_size(), stream::iter(reply))))
    }
}

#[derive(Clone)]
struct TestQuota(QuotaLedger, Arc<AtomicUsize>);

struct Charge {
    _held: vfs_testkit::Charge,
    allocated: Arc<AtomicUsize>,
}

impl QuotaCharge for Charge {
    fn mark_allocated(&mut self) {
        self.allocated.fetch_add(1, Ordering::Relaxed);
    }
}

impl Quota for TestQuota {
    type Charge = Charge;

    fn reserve(&self, bytes: u64) -> Result<Self::Charge, Capacity> {
        self.0
            .reserve(bytes)
            .map(|held| Charge {
                _held: held,
                allocated: Arc::clone(&self.1),
            })
            .ok_or(Capacity::Volume { requested: bytes })
    }
}

impl TestQuota {
    fn new(limit: u64) -> Self {
        Self(QuotaLedger::new(limit), Arc::default())
    }

    fn used(&self) -> u64 {
        self.0.used()
    }

    fn allocations(&self) -> usize {
        self.1.load(Ordering::Relaxed)
    }
}

const FIRST: Key = Key {
    name: "first",
    bytes: b"first",
};
const SECOND: Key = Key {
    name: "second",
    bytes: b"second",
};
const CACHED: Key = Key {
    name: "cached",
    bytes: &[b'c'; 70],
};
const INPUT: Key = Key {
    name: "input",
    bytes: &[b'i'; 40],
};
const LAZY: Key = Key {
    name: "lazy",
    bytes: &[b'l'; 90],
};
const WARM: Key = Key {
    name: "warm-large",
    bytes: &[b'w'; 2 * 64 * 1024],
};

struct VolumeQuota {
    cached: PathBuf,
    charges: TestQuota,
}

impl Quota for VolumeQuota {
    type Charge = Charge;

    fn reserve(&self, bytes: u64) -> Result<Self::Charge, Capacity> {
        let cached = match self.cached.metadata() {
            Ok(metadata) => metadata.len(),
            Err(error) if error.kind() == io::ErrorKind::NotFound => 0,
            Err(_) => return Err(Capacity::Volume { requested: bytes }),
        };
        if bytes > 100_u64.saturating_sub(cached.saturating_add(self.charges.used())) {
            return Err(Capacity::Volume { requested: bytes });
        }
        self.charges.reserve(bytes)
    }
}

#[tokio::test]
async fn reclaims_unpinned_storage_before_refusing_resident_or_transient_load() {
    tokio::time::timeout(DEADLINE, async {
        for (key, resident) in [(INPUT, true), (LAZY, false)] {
            let root = tempfile::tempdir().unwrap();
            let shard = root.path().join("shard");
            std::fs::create_dir(&shard).unwrap();
            std::fs::set_permissions(&shard, std::fs::Permissions::from_mode(0o700)).unwrap();
            let cached = shard.join(CACHED.name);
            std::fs::write(&cached, CACHED.bytes).unwrap();
            let charges = TestQuota::new(100);
            let quota = VolumeQuota {
                cached: cached.clone(),
                charges: charges.clone(),
            };
            assert_eq!(
                quota.reserve(key.byte_len()).err(),
                Some(Capacity::Volume {
                    requested: key.byte_len()
                })
            );
            let store =
                TestStore::open(File::open(root.path()).unwrap(), Layout, 80, quota).unwrap();
            let source = Source(Arc::new(ScriptedSource::new([(key, good(key))])));
            let scope = WorkScope::default();
            let lease = if resident {
                store
                    .acquire_resident(key, source.clone(), &scope)
                    .await
                    .unwrap()
                    .expect("reclaimable space should not bypass eager residency")
            } else {
                store.acquire(key, source.clone(), &scope).await.unwrap()
            };
            assert_eq!(lease.is_resident(), resident);
            contents(&lease, key.bytes).unwrap();
            assert!(!cached.exists());
            assert_eq!(source.0.gets(&key), 1);
            assert_eq!(charges.used(), key.byte_len());
            drop(lease);
            store.drain().await;
            assert_eq!(charges.used(), 0);
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn failed_physical_reclaim_preserves_other_warm_objects() {
    tokio::time::timeout(DEADLINE, async {
        for resident_only in [true, false] {
            let root = tempfile::tempdir().unwrap();
            let alias = root.path().join("still-linked-from-graveyard");
            let quota = VolumeQuota {
                cached: alias.clone(),
                charges: TestQuota::new(100),
            };
            let store =
                TestStore::open(File::open(root.path()).unwrap(), Layout, 120, quota).unwrap();
            for key in [CACHED, FIRST, SECOND] {
                assert!(store.write_resident(key, upload(key), None).await.unwrap());
            }
            let _pins = [
                store.pin_verified(FIRST).unwrap(),
                store.pin_verified(SECOND).unwrap(),
            ];
            std::fs::hard_link(root.path().join("shard").join(CACHED.name), &alias).unwrap();
            let source = Source(Arc::new(ScriptedSource::new([(INPUT, good(INPUT))])));
            let scope = WorkScope::default();
            let error = if resident_only {
                store
                    .acquire_resident(INPUT, source.clone(), &scope)
                    .await
                    .unwrap_err()
            } else {
                store
                    .acquire(INPUT, source.clone(), &scope)
                    .await
                    .unwrap_err()
            };
            assert!(matches!(error, StoreError::Capacity(_)));
            assert_eq!(source.0.gets(&INPUT), 0);
            let admission = store.resident_admission_metrics().sample();
            assert_eq!(admission.scratch_full, 1);
            assert_eq!(admission.reserved_bytes, 0);
            assert!(alias.is_file());
            assert!(!root.path().join("shard").join(CACHED.name).exists());
            assert!(store.pin_verified(FIRST).is_some());
            assert!(store.pin_verified(SECOND).is_some());
        }
    })
    .await
    .unwrap();
}

fn upload(key: Key) -> ObjectStream<io::Error> {
    ObjectStream::new(
        key.byte_len(),
        stream::iter([Ok(Bytes::from_static(key.bytes))]),
    )
}

fn response(bytes: &'static [u8], size: u64) -> Reply {
    Reply::Present {
        declared_size: size,
        chunks: vec![Ok(Bytes::from_static(bytes))],
    }
}

fn good(key: Key) -> Reply {
    response(key.bytes, key.byte_len())
}

type TestStore = Store<Layout, io::Error, Charge>;

fn open_store(
    source: impl IntoIterator<Item = (Key, Reply)>,
    capacity: u64,
) -> io::Result<(tempfile::TempDir, Source, TestStore, TestQuota)> {
    let root = tempfile::tempdir()?;
    let source = Source(std::sync::Arc::new(ScriptedSource::new(source)));
    let quota = TestQuota::new(256);
    let store = Store::open(File::open(root.path())?, Layout, capacity, quota.clone())?;
    Ok((root, source, store, quota))
}

fn contents(lease: &FileLease, expected: &[u8]) -> io::Result<std::fs::Metadata> {
    let file = File::from(lease.fd().try_clone_to_owned()?);
    let mut bytes = vec![0; expected.len()];
    file.read_exact_at(&mut bytes, 0)?;
    assert_eq!(bytes, expected);
    assert!(file.write_at(b"wrong", 0).is_err());
    file.metadata()
}

#[tokio::test]
async fn cancellation_leaves_the_other_waiter_on_one_get() {
    tokio::time::timeout(DEADLINE, async {
        let scope = WorkScope::default();
        let (_root, source, store, quota) = open_store([(FIRST, good(FIRST))], 20).unwrap();
        let gate = source.0.gate_next(FIRST);
        let mut first = Box::pin(store.acquire(FIRST, source.clone(), &scope));
        tokio::select! {
            () = gate.entered() => {},
            _ = &mut first => panic!("GET escaped gate"),
        }
        let mut second = Box::pin(store.acquire(FIRST, source.clone(), &scope));
        assert!(poll!(&mut second).is_pending());
        drop(first);
        gate.release();
        let lease = second.await.unwrap();
        assert_eq!(source.0.gets(&FIRST), 1);
        assert_eq!(store.pinned_bytes(), FIRST.byte_len());
        contents(&lease, FIRST.bytes).unwrap();
        drop(lease);
        store.drain().await;
        assert_eq!(store.pinned_bytes(), 0);
        assert_eq!(quota.used(), 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn final_cancellation_releases_the_charge_and_allows_a_fresh_get() {
    tokio::time::timeout(DEADLINE, async {
        let scope = WorkScope::default();
        let (_root, source, store, quota) =
            open_store([(FIRST, good(FIRST)), (FIRST, good(FIRST))], 20).unwrap();
        let metrics = store.resident_admission_metrics();
        let gate = source.0.gate_next(FIRST);
        let mut first = Box::pin(store.acquire(FIRST, source.clone(), &scope));
        tokio::select! {
            () = gate.entered() => {},
            _ = &mut first => panic!("GET escaped gate"),
        }
        assert_eq!(quota.used(), FIRST.byte_len());
        assert_eq!(metrics.sample().reserved_bytes, FIRST.byte_len());
        drop(first);
        store.drain().await;
        assert_eq!(quota.used(), 0);
        assert_eq!(metrics.sample().reserved_bytes, 0);
        assert_eq!(store.pinned_bytes(), 0);
        let lease = store.acquire(FIRST, source.clone(), &scope).await.unwrap();
        assert_eq!(source.0.gets(&FIRST), 2);
        contents(&lease, FIRST.bytes).unwrap();
        drop(gate);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn lazy_fallback_coalesces_without_taking_a_reserved_slot() {
    tokio::time::timeout(DEADLINE, async {
        let scope = WorkScope::default();
        let (root, source, store, quota) =
            open_store([(FIRST, good(FIRST)), (SECOND, good(SECOND))], 6).unwrap();
        let gate = source.0.gate_next(SECOND);
        let mut slower = Box::pin(store.acquire(SECOND, source.clone(), &scope));
        tokio::select! {
            () = gate.entered() => {},
            _ = &mut slower => panic!("GET escaped gate"),
        }
        let transient = store.acquire(FIRST, source.clone(), &scope).await.unwrap();
        assert!(!transient.is_resident());
        assert_eq!(contents(&transient, FIRST.bytes).unwrap().nlink(), 1);
        let again = store.acquire(FIRST, source.clone(), &scope).await.unwrap();
        gate.release();
        let pinned = slower.await.unwrap();
        assert!(pinned.is_resident());
        assert_eq!(source.0.gets(&FIRST), 1);
        assert_eq!(source.0.gets(&SECOND), 1);
        assert_eq!(
            contents(&transient, FIRST.bytes).unwrap().ino(),
            contents(&again, FIRST.bytes).unwrap().ino()
        );
        assert_eq!(quota.used(), FIRST.byte_len() + SECOND.byte_len());
        drop(transient);
        assert_eq!(quota.used(), FIRST.byte_len() + SECOND.byte_len());
        drop(again);
        store.drain().await;
        assert_eq!(quota.used(), SECOND.byte_len());
        assert!(root.path().join("shard/second").is_file());
        assert!(!root.path().join("shard/first").exists());
        contents(&pinned, SECOND.bytes).unwrap();
        drop(pinned);
        store.drain().await;
        assert_eq!(store.pinned_bytes(), 0);
        assert_eq!(quota.used(), 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn missing_corrupt_short_and_quota_exhausted_fail_without_a_file() {
    tokio::time::timeout(DEADLINE, async {
        let scope = WorkScope::default();
        let (root, source, store, quota) = open_store(
            [
                (FIRST, Reply::Missing),
                (FIRST, response(b"wrong", FIRST.byte_len())),
                (FIRST, response(b"fir", FIRST.byte_len())),
            ],
            20,
        )
        .unwrap();
        let rejected_root = tempfile::tempdir().unwrap();
        let rejected_store = Store::open(
            File::open(rejected_root.path()).unwrap(),
            Layout,
            20,
            TestQuota::new(2),
        )
        .unwrap();
        assert!(matches!(
            rejected_store
                .acquire_resident(FIRST, source.clone(), &scope)
                .await
                .unwrap_err(),
            StoreError::Capacity(Capacity::Volume { requested: 5 })
        ));
        let rejected = rejected_store
            .acquire(FIRST, source.clone(), &scope)
            .await
            .unwrap_err();
        assert!(matches!(
            rejected,
            StoreError::Capacity(Capacity::Volume { requested: 5 })
        ));
        assert_eq!(source.0.gets(&FIRST), 0);
        let missing = store
            .acquire(FIRST, source.clone(), &scope)
            .await
            .unwrap_err();
        assert!(matches!(missing, StoreError::Missing));
        for _ in 0..2 {
            let refused = store
                .acquire(FIRST, source.clone(), &scope)
                .await
                .unwrap_err();
            assert!(matches!(refused, StoreError::Corrupt));
        }
        assert_eq!(source.0.gets(&FIRST), 3);
        store.drain().await;
        assert_eq!(store.pinned_bytes(), 0);
        assert_eq!(quota.used(), 0);
        assert_eq!(
            std::fs::read_dir(root.path().join("tmp")).unwrap().count(),
            0
        );
        assert!(!root.path().join("shard/first").exists());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn warm_verification_does_not_stall_unrelated_publication() {
    tokio::time::timeout(DEADLINE, async {
        let budget = WARM.byte_len() + 100;
        let root = tempfile::tempdir().unwrap();
        let source = Source(Arc::new(ScriptedSource::new([(SECOND, good(SECOND))])));
        let quota = TestQuota::new(budget);
        let store = Store::open(
            File::open(root.path()).unwrap(),
            Layout,
            budget,
            quota.clone(),
        )
        .unwrap();
        assert!(
            store
                .write_resident(WARM, upload(WARM), None)
                .await
                .unwrap()
        );
        drop(store);

        let warm = Store::open(File::open(root.path()).unwrap(), Layout, budget, quota).unwrap();
        let (started, verifying) = oneshot::channel();
        let (resume, released) = oneshot::channel();
        *WARM_VERIFICATION.lock().await = Some(VerificationGate {
            started,
            resume: released,
        });
        let scope = WorkScope::default();
        let mut waiting = Box::pin(warm.acquire(WARM, source.clone(), &scope));
        tokio::select! {
            started = verifying => started.unwrap(),
            _ = &mut waiting => panic!("warm verification escaped its gate"),
        }

        assert!(
            warm.write_resident(FIRST, upload(FIRST), None)
                .await
                .unwrap()
        );
        let cold = warm.acquire(SECOND, source.clone(), &scope).await.unwrap();
        contents(&cold, SECOND.bytes).unwrap();
        resume.send(()).unwrap();

        contents(&waiting.await.unwrap(), WARM.bytes).unwrap();
        assert_eq!(warm.warm_verified_bytes(), WARM.byte_len());
        assert_eq!(source.0.gets(&WARM), 0);
        assert_eq!(source.0.gets(&SECOND), 1);
    })
    .await
    .expect("unrelated publication did not finish while warm verification was blocked");
}

#[tokio::test]
async fn reopen_verifies_warm_bytes_without_an_upstream_probe() {
    tokio::time::timeout(DEADLINE, async {
        let scope = WorkScope::default();
        let (root, source, store, quota) =
            open_store([(FIRST, good(FIRST)), (FIRST, good(FIRST))], 20).unwrap();
        let lease = store.acquire(FIRST, source.clone(), &scope).await.unwrap();
        drop(lease);
        store.drain().await;
        drop(store);

        let warm =
            Store::open(File::open(root.path()).unwrap(), Layout, 20, quota.clone()).unwrap();
        let lease = warm.acquire(FIRST, source.clone(), &scope).await.unwrap();
        contents(&lease, FIRST.bytes).unwrap();
        assert_eq!(warm.warm_verifications(), 1);
        assert_eq!(warm.warm_verified_bytes(), FIRST.byte_len());
        drop(lease);
        let lease = warm.acquire(FIRST, source.clone(), &scope).await.unwrap();
        assert_eq!(warm.warm_verifications(), 1);
        drop(lease);
        warm.drain().await;
        drop(warm);

        let path = root.path().join("shard/first");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::write(&path, b"wrong").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o400)).unwrap();
        let final_store =
            Store::open(File::open(root.path()).unwrap(), Layout, 20, quota.clone()).unwrap();
        let lease = final_store
            .acquire(FIRST, source.clone(), &scope)
            .await
            .unwrap();
        contents(&lease, FIRST.bytes).unwrap();
        assert_eq!(source.0.gets(&FIRST), 2);
        assert_eq!(final_store.local_corruptions(), 1);
        drop(lease);
        assert_eq!(final_store.pinned_bytes(), 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn warm_length_and_mode_mismatches_are_replaced() {
    tokio::time::timeout(DEADLINE, async {
        for (bytes, mode) in [(b"bad".as_slice(), 0o400), (FIRST.bytes, 0o600)] {
            let (root, source, store, quota) = open_store([(FIRST, good(FIRST))], 20).unwrap();
            drop(store);
            std::fs::create_dir(root.path().join("shard")).unwrap();
            std::fs::set_permissions(
                root.path().join("shard"),
                std::fs::Permissions::from_mode(0o700),
            )
            .unwrap();
            let path = root.path().join("shard/first");
            std::fs::write(&path, bytes).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            let store = Store::open(File::open(root.path()).unwrap(), Layout, 20, quota).unwrap();
            let lease = store
                .acquire(FIRST, source.clone(), &WorkScope::default())
                .await
                .unwrap();
            contents(&lease, FIRST.bytes).unwrap();
            assert_eq!(source.0.gets(&FIRST), 1);
            assert_eq!(store.local_corruptions(), 1);
            assert_eq!(
                std::fs::metadata(path).unwrap().permissions().mode() & 0o777,
                0o400
            );
        }
    })
    .await
    .unwrap();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct DirectoryKey(Key);

fn root_with_shared_child(
    name: &[u8],
) -> Result<Directory<DirectoryKey, Key, ()>, Box<dyn std::error::Error>> {
    let sibling = Entry::new(name.into(), EntryKind::Directory(DirectoryKey(SECOND)))?;
    let shared = Entry::new(
        b"llvm".as_slice().into(),
        EntryKind::Directory(DirectoryKey(FIRST)),
    )?;
    Ok(Directory::new([sibling, shared].into())?)
}

fn subtree(root: &Directory<DirectoryKey, Key, ()>) -> Option<DirectoryKey> {
    match root.lookup(b"llvm")?.kind() {
        EntryKind::Directory(key) => Some(*key),
        _ => None,
    }
}

#[tokio::test]
async fn separate_roots_fetch_and_decode_their_shared_child_once() {
    tokio::time::timeout(DEADLINE, async {
        let scope = WorkScope::default();
        let (_root, source, store, _quota) = open_store([(FIRST, good(FIRST))], 20).unwrap();
        let store = Arc::new(store);
        let metadata = DirectoryCache::new(100);
        let decode_count = Arc::new(AtomicUsize::new(0));
        let load = |id: DirectoryKey| {
            let store = Arc::clone(&store);
            let decode_count = Arc::clone(&decode_count);
            let source = source.clone();
            let scope = scope.clone();
            move || async move {
                let lease = store
                    .acquire(id.0, source.clone(), &scope)
                    .await
                    .map_err(io::Error::other)?;
                let file = File::from(lease.fd().try_clone_to_owned()?);
                let mut name = vec![0; 5];
                file.read_exact_at(&mut name, 0)?;
                decode_count.fetch_add(1, Ordering::Relaxed);
                let leaf = Entry::new(
                    name.into(),
                    EntryKind::<DirectoryKey, _, ()>::File {
                        content: SECOND,
                        length: SECOND.byte_len(),
                        executable: false,
                    },
                )
                .map_err(io::Error::other)?;
                let dir = Directory::new([leaf].into()).map_err(io::Error::other)?;
                Ok::<_, io::Error>((dir, 20))
            }
        };
        let root_one = root_with_shared_child(b"first_root_only").unwrap();
        let root_two = root_with_shared_child(b"different_root_only").unwrap();
        let child_one = subtree(&root_one).unwrap();
        let child_two = subtree(&root_two).unwrap();
        let gate = source.0.gate_next(FIRST);
        let mut first = Box::pin(metadata.resolve(child_one, load(child_one)));
        tokio::select! {
            () = gate.entered() => {},
            _ = &mut first => panic!("GET escaped gate"),
        }
        let mut second = Box::pin(metadata.resolve(child_two, load(child_two)));
        assert!(poll!(&mut second).is_pending());
        gate.release();
        let (first, second) = tokio::join!(first, second);
        let first = first.unwrap();
        assert!(Arc::ptr_eq(&first, &second.unwrap()));
        assert!(first.lookup(b"first").is_some());
        assert_eq!(source.0.gets(&FIRST), 1);
        assert_eq!(decode_count.load(Ordering::Relaxed), 1);

        let mut nodes_one = NodeIds::new(MountGeneration::new(2, 1));
        let mut nodes_two = NodeIds::new(MountGeneration::new(2, 2));
        assert_ne!(nodes_one.allocate().unwrap(), nodes_two.allocate().unwrap());
    })
    .await
    .unwrap();
}

const OVERSIZED: Key = Key {
    name: "oversized",
    bytes: &[b'x'; 128],
};

#[tokio::test]
async fn eager_promotes_a_live_transient_without_another_get() {
    tokio::time::timeout(DEADLINE, async {
        let (_root, source, store, quota) =
            open_store([(FIRST, good(FIRST)), (SECOND, good(SECOND))], 6).unwrap();
        let scope = WorkScope::default();
        let pinned = store.acquire(FIRST, source.clone(), &scope).await.unwrap();
        let transient = store.acquire(SECOND, source.clone(), &scope).await.unwrap();
        assert!(!transient.is_resident());
        drop(pinned);
        let later = store
            .acquire_resident(SECOND, source.clone(), &scope)
            .await
            .unwrap()
            .unwrap();
        assert!(later.is_resident());
        assert!(store.open_local(SECOND).unwrap().is_some());
        assert_eq!(source.0.gets(&SECOND), 1);
        assert_eq!(
            contents(&transient, SECOND.bytes).unwrap().ino(),
            contents(&later, SECOND.bytes).unwrap().ino()
        );
        assert_eq!(quota.allocations(), 2);
        drop((transient, later));
        store.drain().await;
        assert_eq!(quota.used(), 0);
    })
    .await
    .unwrap();
}

#[test]
fn scope_drains_last_transient_unlink() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        tokio::time::timeout(DEADLINE, async {
            let (_root, source, store, quota) = open_store([(FIRST, good(FIRST))], 0).unwrap();
            let first_scope = WorkScope::default();
            let last_scope = WorkScope::default();
            let first = store
                .acquire(FIRST, source.clone(), &first_scope)
                .await
                .unwrap();
            let last = store
                .acquire(FIRST, source.clone(), &last_scope)
                .await
                .unwrap();
            assert!(!first.is_resident() && !last.is_resident());
            assert_eq!(source.0.gets(&FIRST), 1);

            let (resume, blocked) = oneshot::channel();
            let (started, ready) = oneshot::channel();
            let pool_task = tokio::task::spawn_blocking(move || {
                let _ = started.send(());
                let _ = blocked.blocking_recv();
            });
            ready.await.unwrap();

            drop(first);
            assert!(poll!(Box::pin(first_scope.drain())).is_ready());
            assert_eq!(quota.used(), FIRST.byte_len());
            drop(last);
            assert_eq!(quota.used(), FIRST.byte_len());
            let mut drain = Box::pin(last_scope.drain());
            assert!(
                poll!(&mut drain).is_pending(),
                "scope returned before transient cleanup"
            );
            resume.send(()).unwrap();
            drain.await;
            assert_eq!(quota.used(), 0);
            pool_task.await.unwrap();
        })
        .await
        .unwrap();
    });
}

#[tokio::test]
async fn fdless_pin_retains_resident_charge_and_prevents_eviction() {
    tokio::time::timeout(DEADLINE, async {
        let (root, source, store, quota) =
            open_store([(FIRST, good(FIRST)), (SECOND, good(SECOND))], 6).unwrap();
        let scope = WorkScope::default();
        let lease = store.acquire(FIRST, source.clone(), &scope).await.unwrap();
        let pin = lease.into_resident_pin().unwrap();
        assert_eq!(quota.used(), FIRST.byte_len());
        assert_eq!(store.pinned_bytes(), FIRST.byte_len());
        assert!(
            store
                .acquire_resident(SECOND, source.clone(), &scope)
                .await
                .unwrap()
                .is_none()
        );
        assert!(root.path().join("shard/first").is_file());
        assert_eq!(source.0.gets(&FIRST), 1);
        assert_eq!(source.0.gets(&SECOND), 0);

        drop(pin);
        assert_eq!(quota.used(), 0);
        assert_eq!(store.pinned_bytes(), 0);
        assert_eq!(source.0.gets(&FIRST), 1);
        assert_eq!(source.0.gets(&SECOND), 0);
        let second = store
            .acquire_resident(SECOND, source.clone(), &scope)
            .await
            .unwrap()
            .unwrap();
        assert!(!root.path().join("shard/first").exists());
        assert_eq!(source.0.gets(&FIRST), 1);
        assert_eq!(source.0.gets(&SECOND), 1);
        assert_eq!(quota.used(), SECOND.byte_len());
        drop(second);
        assert_eq!(quota.used(), 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn fast_pin_keeps_the_existing_charge_after_the_lease_drops() {
    tokio::time::timeout(DEADLINE, async {
        let (_root, source, store, quota) = open_store([(FIRST, good(FIRST))], 20).unwrap();
        let lease = store
            .acquire(FIRST, source, &WorkScope::default())
            .await
            .unwrap();
        let pin = store.pin_verified(FIRST).unwrap();
        drop(lease);
        assert_eq!(quota.used(), FIRST.byte_len());
        drop(pin);
        assert_eq!(quota.used(), 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn oversized_owned_file_releases_transient_and_retains_any_copy_charge() {
    tokio::time::timeout(DEADLINE, async {
        let (root, source, store, store_quota) =
            open_store([(OVERSIZED, good(OVERSIZED))], 16).unwrap();
        let scope = WorkScope::default();
        let owned_quota = TestQuota::new(128);
        let destination = root.path().join("workspace/object");
        assert!(
            store
                .acquire_resident(OVERSIZED, source.clone(), &scope)
                .await
                .unwrap()
                .is_none()
        );
        let owned = store
            .fetch_owned(
                OVERSIZED,
                &destination,
                owned_quota.clone(),
                source.clone(),
                &scope,
            )
            .await
            .unwrap();
        assert_eq!(source.0.gets(&OVERSIZED), 1);
        assert_eq!(std::fs::read(&destination).unwrap(), OVERSIZED.bytes);
        let metadata = std::fs::metadata(&destination).unwrap();
        assert!(metadata.blocks() > 0);
        assert_eq!(metadata.nlink(), 1);
        store.drain().await;
        assert_eq!(
            std::fs::read_dir(root.path().join("tmp")).unwrap().count(),
            0
        );
        assert_eq!(store.pinned_bytes(), 0);
        assert_eq!(store_quota.used(), 0);
        assert_eq!(store_quota.allocations(), 1);
        let copy_bytes = 128 * u64::try_from(owned_quota.allocations()).unwrap();
        assert_eq!(owned_quota.used(), copy_bytes);
        let charge = owned.adopt();
        assert_eq!(owned_quota.used(), copy_bytes);
        std::fs::remove_file(&destination).unwrap();
        drop(charge);
        assert_eq!(owned_quota.used(), 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn unaccepted_owned_publication_unlinks_before_releasing_its_charge() {
    tokio::time::timeout(DEADLINE, async {
        let (root, source, store, store_quota) =
            open_store([(OVERSIZED, good(OVERSIZED))], 16).unwrap();
        let scope = WorkScope::default();
        let owned_quota = TestQuota::new(128);
        let destination = root.path().join("workspace/object");
        let owned = store
            .fetch_owned(
                OVERSIZED,
                &destination,
                owned_quota.clone(),
                source.clone(),
                &scope,
            )
            .await
            .unwrap();
        assert!(destination.exists());
        drop(owned);
        assert!(!destination.exists());
        assert_eq!(owned_quota.used(), 0);
        store.drain().await;
        assert_eq!(store_quota.used(), 0);
        assert_eq!(store_quota.allocations(), 1);
        assert_eq!(source.0.gets(&OVERSIZED), 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn oversized_owned_requests_join_lazy_but_materialize_private_inodes() {
    tokio::time::timeout(DEADLINE, async {
        let (root, source, store, quota) = open_store([(OVERSIZED, good(OVERSIZED))], 16).unwrap();
        let scope = WorkScope::default();
        let lazy_quota = quota;
        let first_quota = TestQuota::new(128);
        let second_quota = TestQuota::new(128);
        let first_path = root.path().join("first/object");
        let second_path = root.path().join("second/object");
        let lazy_gate = source.0.gate_next(OVERSIZED);
        let mut lazy = Box::pin(store.acquire(OVERSIZED, source.clone(), &scope));
        tokio::select! { () = lazy_gate.entered() => {}, _ = &mut lazy => panic!("lazy GET escaped gate") }
        let mut first = Box::pin(store.fetch_owned(OVERSIZED, &first_path, first_quota.clone(), source.clone(), &scope));
        let mut second = Box::pin(store.fetch_owned(OVERSIZED, &second_path, second_quota.clone(), source.clone(), &scope));
        assert!(poll!(&mut first).is_pending());
        assert!(poll!(&mut second).is_pending());
        assert_eq!((lazy_quota.used(), first_quota.used(), second_quota.used()), (128, 0, 0));
        lazy_gate.release();
        let (lazy, first, second) = tokio::join!(lazy, first, second);
        let lazy = lazy.unwrap();
        let first = first.unwrap();
        let second = second.unwrap();
        let lazy_metadata = contents(&lazy, OVERSIZED.bytes).unwrap();
        let first_metadata = std::fs::metadata(&first_path).unwrap();
        let second_metadata = std::fs::metadata(&second_path).unwrap();
        assert_eq!(source.0.gets(&OVERSIZED), 1);
        assert_eq!(lazy_metadata.nlink(), 1);
        assert_ne!(first_metadata.ino(), lazy_metadata.ino());
        assert_ne!(second_metadata.ino(), lazy_metadata.ino());
        assert_ne!(first_metadata.ino(), second_metadata.ino());
        assert_eq!(std::fs::read(&first_path).unwrap(), OVERSIZED.bytes);
        assert_eq!(std::fs::read(&second_path).unwrap(), OVERSIZED.bytes);
        assert_eq!(store.pinned_bytes(), 0);
        drop(lazy);
        drop(first);
        drop(second);
        store.drain().await;
        assert!(!first_path.exists());
        assert!(!second_path.exists());
        assert_eq!((lazy_quota.used(), first_quota.used(), second_quota.used()), (0, 0, 0));
    }).await.unwrap();
}

#[tokio::test]
async fn admitted_eager_and_lazy_requests_share_one_get() {
    tokio::time::timeout(DEADLINE, async {
        let (_root, source, store, quota) = open_store([(FIRST, good(FIRST))], 20).unwrap();
        let scope = WorkScope::default();
        let gate = source.0.gate_next(FIRST);
        let mut eager = Box::pin(store.acquire_resident(FIRST, source.clone(), &scope));
        tokio::select! { () = gate.entered() => {}, _ = &mut eager => panic!("GET escaped gate") }
        let mut lazy = Box::pin(store.acquire(FIRST, source.clone(), &scope));
        assert!(poll!(&mut lazy).is_pending());
        gate.release();
        let (eager, lazy) = tokio::join!(eager, lazy);
        let eager = eager.unwrap().unwrap();
        let lazy = lazy.unwrap();
        assert_eq!(source.0.gets(&FIRST), 1);
        assert!(eager.is_resident());
        assert_eq!(
            contents(&eager, FIRST.bytes).unwrap().ino(),
            contents(&lazy, FIRST.bytes).unwrap().ino()
        );
        drop(eager);
        drop(lazy);
        store.drain().await;
        assert_eq!(store.pinned_bytes(), 0);
        assert_eq!(quota.used(), 0);
    })
    .await
    .unwrap();
}

struct PolicyGate {
    key: Key,
    entered: oneshot::Sender<()>,
    resume: oneshot::Receiver<()>,
}

#[derive(Clone, Default)]
struct GatedLayout {
    gate: Arc<parking_lot::Mutex<Option<PolicyGate>>>,
}

impl GatedLayout {
    fn gate_next(&self, key: Key) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (resume_tx, resume_rx) = oneshot::channel();
        *self.gate.lock() = Some(PolicyGate {
            key,
            entered: entered_tx,
            resume: resume_rx,
        });
        (entered_rx, resume_tx)
    }
}

impl PartitionLayout for GatedLayout {
    type Key = Key;

    fn object_path(&self, key: &Key) -> io::Result<ObjectPath> {
        Layout.object_path(key)
    }

    fn parse_object(&self, shard: &str, file: &str, size: u64) -> Option<Key> {
        Layout.parse_object(shard, file, size)
    }

    fn file_policy(&self, key: &Key) -> FilePolicy {
        let gate = {
            let mut slot = self.gate.lock();
            if slot.as_ref().is_some_and(|pending| pending.key == *key) {
                slot.take()
            } else {
                None
            }
        };
        if let Some(gate) = gate {
            let _ = gate.entered.send(());
            let _ = gate.resume.blocking_recv();
        }
        Layout.file_policy(key)
    }

    fn directory_mode(&self) -> UnixMode {
        Layout.directory_mode()
    }

    fn group(&self) -> Option<GroupId> {
        Layout.group()
    }
}

#[tokio::test]
async fn purge_fences_late_resident_publisher_and_upload() {
    tokio::time::timeout(DEADLINE, async {
        let root = tempfile::tempdir().unwrap();
        let layout = GatedLayout::default();
        let quota = TestQuota::new(256);
        let store = Store::open(
            File::open(root.path()).unwrap(),
            layout.clone(),
            64,
            quota.clone(),
        )
        .unwrap();
        let source = Source(Arc::new(ScriptedSource::new([
            (FIRST, good(FIRST)),
            (FIRST, good(FIRST)),
        ])));
        let scope = WorkScope::default();

        // 1. Late publisher on `acquire`: stream finishes and verifies, then pauses right before
        // `publish` inside `file_policy`. Purging must poison and fence publication.
        let (entered, resume) = layout.gate_next(FIRST);
        let mut inflight = Box::pin(store.acquire(FIRST, source.clone(), &scope));
        tokio::select! {
            ready = entered => ready.unwrap(),
            _ = &mut inflight => panic!("acquire escaped file_policy gate"),
        }
        assert_eq!(store.purge_generation(), 0);
        let metrics = store.resident_admission_metrics();
        assert_eq!(metrics.sample().reserved_bytes, FIRST.byte_len());
        assert_eq!(store.purge(FIRST).unwrap(), 1);
        assert_eq!(store.purge_generation(), 1);
        assert_eq!(metrics.sample().reserved_bytes, 0);

        let gate = source.0.gate_next(FIRST);
        let mut replacement = Box::pin(store.acquire_resident(FIRST, source.clone(), &scope));
        tokio::select! {
            () = gate.entered() => {},
            _ = &mut replacement => panic!("replacement escaped its GET gate"),
        }
        resume.send(()).unwrap();
        let err = inflight.await.unwrap_err();
        assert!(matches!(err, StoreError::Purged { generation: 1 }));
        assert!(matches!(err.into_view_error(), ViewError::Denied));
        store.drain().await;
        assert_eq!(metrics.sample().reserved_bytes, FIRST.byte_len());
        assert!(!root.path().join("shard/first").exists());
        assert!(store.open_local(FIRST).unwrap().is_none());
        assert!(store.pin_verified(FIRST).is_none());
        assert_eq!(store.pinned_bytes(), 0);
        assert_eq!(quota.used(), FIRST.byte_len());
        assert_eq!(
            std::fs::read_dir(root.path().join("tmp")).unwrap().count(),
            0
        );
        gate.release();
        let lease = replacement.await.unwrap().unwrap();
        contents(&lease, FIRST.bytes).unwrap();
        assert_eq!(metrics.sample().reserved_bytes, 0);
        assert_eq!(source.0.gets(&FIRST), 2);
        drop(lease);

        // 2. Late publisher on `write_resident`: verified bytes staged before purge cannot publish
        // after purge advances the generation.
        let (entered, resume) = layout.gate_next(SECOND);
        let mut uploading = Box::pin(store.write_resident(SECOND, upload(SECOND), None));
        tokio::select! {
            ready = entered => ready.unwrap(),
            _ = &mut uploading => panic!("write_resident escaped file_policy gate"),
        }
        assert_eq!(metrics.sample().reserved_bytes, SECOND.byte_len());
        assert_eq!(store.purge(SECOND).unwrap(), 2);
        assert_eq!(metrics.sample().reserved_bytes, 0);
        resume.send(()).unwrap();
        assert!(matches!(
            uploading.await.unwrap_err(),
            StoreError::Purged { generation: 2 }
        ));
        store.drain().await;
        assert!(!root.path().join("shard/second").exists());
        assert!(store.open_local(SECOND).unwrap().is_none());
        assert_eq!(quota.used(), 0);
        assert_eq!(
            std::fs::read_dir(root.path().join("tmp")).unwrap().count(),
            0
        );
        assert!(root.path().join("shard/first").is_file());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn purge_poisons_inflight_and_retained_transients_without_breaking_open_fds() {
    tokio::time::timeout(DEADLINE, async {
        let root = tempfile::tempdir().unwrap();
        let layout = GatedLayout::default();
        let quota = TestQuota::new(256);
        // Zero resident capacity forces `acquire` onto the transient path.
        let store = Store::open(
            File::open(root.path()).unwrap(),
            layout.clone(),
            0,
            quota.clone(),
        )
        .unwrap();
        let source = Source(Arc::new(ScriptedSource::new([
            (SECOND, good(SECOND)),
            (SECOND, good(SECOND)),
            (SECOND, good(SECOND)),
            (SECOND, Reply::Missing),
        ])));
        let scope = WorkScope::default();

        // 1. In-flight transient paused right before handoff is fenced by purge.
        let (entered, resume) = layout.gate_next(SECOND);
        let mut inflight = Box::pin(store.acquire(SECOND, source.clone(), &scope));
        tokio::select! {
            ready = entered => ready.unwrap(),
            _ = &mut inflight => panic!("transient acquire escaped file_policy gate"),
        }
        assert_eq!(store.purge(SECOND).unwrap(), 1);
        resume.send(()).unwrap();
        let err = inflight.await.unwrap_err();
        assert!(matches!(err, StoreError::Purged { generation: 1 }));
        assert!(matches!(err.into_view_error(), ViewError::Denied));
        store.drain().await;
        assert_eq!(quota.used(), 0);
        assert_eq!(
            std::fs::read_dir(root.path().join("tmp")).unwrap().count(),
            0
        );

        // 2. Retained completed transient: existing holder keeps its open FD, while post-purge
        // callers cannot join the poisoned transient flight.
        let pre_purge = store.acquire(SECOND, source.clone(), &scope).await.unwrap();
        assert!(!pre_purge.is_resident());
        let pre_meta = contents(&pre_purge, SECOND.bytes).unwrap();
        assert_eq!(pre_meta.nlink(), 1);

        assert_eq!(store.purge(SECOND).unwrap(), 2);
        // Existing open FD remains readable.
        contents(&pre_purge, SECOND.bytes).unwrap();

        // Post-purge caller must start a fresh fetch instead of joining `pre_purge`'s flight.
        let post_purge = store.acquire(SECOND, source.clone(), &scope).await.unwrap();
        assert!(!post_purge.is_resident());
        let post_meta = contents(&post_purge, SECOND.bytes).unwrap();
        assert_ne!(pre_meta.ino(), post_meta.ino());
        assert_eq!(source.0.gets(&SECOND), 3);

        // Purging again when upstream has obliterated the object prevents joining `post_purge`.
        assert_eq!(store.purge(SECOND).unwrap(), 3);
        let missing = store
            .acquire(SECOND, source.clone(), &scope)
            .await
            .unwrap_err();
        assert!(matches!(missing, StoreError::Missing));
        assert_eq!(source.0.gets(&SECOND), 4);
        // Existing holders can still read their already-open descriptors until dropped.
        contents(&pre_purge, SECOND.bytes).unwrap();
        contents(&post_purge, SECOND.bytes).unwrap();

        drop(pre_purge);
        drop(post_purge);
        store.drain().await;
        assert_eq!(quota.used(), 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn purge_unlinks_pinned_entry_preserves_open_fd_and_isolates_unrelated_keys() {
    tokio::time::timeout(DEADLINE, async {
        let scope = WorkScope::default();
        let (root, source, store, quota) = open_store(
            [
                (FIRST, good(FIRST)),
                (SECOND, good(SECOND)),
                (FIRST, good(FIRST)),
            ],
            64,
        )
        .unwrap();

        let first_lease = store.acquire(FIRST, source.clone(), &scope).await.unwrap();
        let first_pin = store.pin_verified(FIRST).unwrap();
        let second_lease = store.acquire(SECOND, source.clone(), &scope).await.unwrap();
        assert!(first_lease.is_resident());
        assert!(second_lease.is_resident());
        assert_eq!(store.pinned_bytes(), FIRST.byte_len() + SECOND.byte_len());
        assert!(root.path().join("shard/first").is_file());
        assert!(root.path().join("shard/second").is_file());

        // Purge `FIRST` while pinned by both `first_lease` and `first_pin`.
        assert_eq!(store.purge(FIRST).unwrap(), 1);
        assert!(!root.path().join("shard/first").exists());
        assert!(store.open_local(FIRST).unwrap().is_none());
        assert!(store.pin_verified(FIRST).is_none());
        assert_eq!(store.pinned_bytes(), SECOND.byte_len());

        // Existing open FD for `FIRST` remains readable; unrelated `SECOND` is untouched.
        contents(&first_lease, FIRST.bytes).unwrap();
        assert!(root.path().join("shard/second").is_file());
        assert!(store.open_local(SECOND).unwrap().is_some());
        assert!(store.pin_verified(SECOND).is_some());

        // Re-acquiring `FIRST` creates a fresh residency; dropping the old pre-purge lease and pin
        // must not unpin the replacement or corrupt `pinned_bytes`.
        let replacement = store.acquire(FIRST, source.clone(), &scope).await.unwrap();
        assert!(replacement.is_resident());
        assert_eq!(source.0.gets(&FIRST), 2);
        assert_eq!(store.pinned_bytes(), FIRST.byte_len() + SECOND.byte_len());

        drop(first_lease);
        drop(first_pin);
        assert_eq!(store.pinned_bytes(), FIRST.byte_len() + SECOND.byte_len());
        assert!(root.path().join("shard/first").is_file());
        contents(&replacement, FIRST.bytes).unwrap();

        drop(replacement);
        drop(second_lease);
        store.drain().await;
        assert_eq!(store.pinned_bytes(), 0);
        assert_eq!(quota.used(), 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn purge_does_not_interrupt_unrelated_inflight_acquisition() {
    tokio::time::timeout(DEADLINE, async {
        let scope = WorkScope::default();
        let (root, source, store, quota) =
            open_store([(FIRST, good(FIRST)), (SECOND, good(SECOND))], 64).unwrap();
        let gate = source.0.gate_next(FIRST);
        let mut inflight = Box::pin(store.acquire(FIRST, source.clone(), &scope));
        tokio::select! {
            () = gate.entered() => {},
            _ = &mut inflight => panic!("GET escaped gate"),
        }

        // Purging an unrelated key while `FIRST` is in flight must not abort `FIRST`.
        assert_eq!(store.purge(SECOND).unwrap(), 1);
        gate.release();
        let lease = inflight.await.unwrap();
        assert!(lease.is_resident());
        contents(&lease, FIRST.bytes).unwrap();
        assert!(root.path().join("shard/first").is_file());
        assert_eq!(source.0.gets(&FIRST), 1);

        drop(lease);
        store.drain().await;
        assert_eq!(store.pinned_bytes(), 0);
        assert_eq!(quota.used(), 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn purge_fences_fetch_owned_before_adopt() {
    tokio::time::timeout(DEADLINE, async {
        let root = tempfile::tempdir().unwrap();
        let layout = GatedLayout::default();
        let store = Store::open(
            File::open(root.path()).unwrap(),
            layout.clone(),
            0,
            TestQuota::new(256),
        )
        .unwrap();
        let request_quota = TestQuota::new(256);
        let source = Source(Arc::new(ScriptedSource::new([(FIRST, good(FIRST))])));
        let scope = WorkScope::default();
        let destination = root.path().join("owned/target");

        let _lease = store.acquire(FIRST, source.clone(), &scope).await.unwrap();
        // The verified backing is already available; pause the destination link itself.
        let (entered, resume) = layout.gate_next(FIRST);
        let mut owned = Box::pin(store.fetch_owned(
            FIRST,
            &destination,
            request_quota.clone(),
            source.clone(),
            &scope,
        ));
        tokio::select! {
            ready = entered => ready.unwrap(),
            _ = &mut owned => panic!("fetch_owned escaped file_policy gate"),
        }
        assert_eq!(store.purge(FIRST).unwrap(), 1);
        resume.send(()).unwrap();
        assert!(matches!(
            owned.await,
            Err(StoreError::Purged { generation: 1 })
        ));
        assert_eq!(source.0.gets(&FIRST), 1);
        store.drain().await;
        assert!(!destination.exists());
        assert_eq!(
            std::fs::read_dir(root.path().join("owned"))
                .unwrap()
                .count(),
            0
        );
        assert_eq!(request_quota.used(), 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn failed_purge_unlink_still_removes_entry_from_index() {
    tokio::time::timeout(DEADLINE, async {
        let scope = WorkScope::default();
        let (root, source, store, _quota) = open_store([(FIRST, good(FIRST))], 64).unwrap();
        let lease = store.acquire(FIRST, source.clone(), &scope).await.unwrap();
        assert!(lease.is_resident());
        assert_eq!(store.pinned_bytes(), FIRST.byte_len());
        let shard = root.path().join("shard");
        assert!(shard.join(FIRST.name).is_file());

        // Make the shard directory read-only so `unlinkat` fails (non-root) and verify that
        // `purge` still removes `FIRST` from the index so it is immediately unservable.
        std::fs::set_permissions(&shard, std::fs::Permissions::from_mode(0o500)).unwrap();
        let outcome = store.purge(FIRST);
        assert!(store.open_local(FIRST).unwrap().is_none());
        assert!(store.pin_verified(FIRST).is_none());
        assert_eq!(store.pinned_bytes(), 0);

        // Restore permissions so tempdir cleanup and retry succeed.
        std::fs::set_permissions(&shard, std::fs::Permissions::from_mode(0o700)).unwrap();
        if outcome.is_err() {
            assert!(store.purge(FIRST).is_ok());
        }
        assert!(!shard.join(FIRST.name).exists());
        drop(lease);
        store.drain().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn directory_cache_purge_evicts_cached_entries_and_fences_late_decode() {
    tokio::time::timeout(DEADLINE, async {
        let metadata = DirectoryCache::<DirectoryKey, Vec<u8>, io::Error>::new(256);
        let target = DirectoryKey(FIRST);
        let unrelated = DirectoryKey(SECOND);

        metadata.intern(target, Arc::new(b"secret-dir".to_vec()), 16);
        metadata.intern(unrelated, Arc::new(b"keep-dir".to_vec()), 16);
        assert!(metadata.contains(target));
        assert!(metadata.contains(unrelated));
        assert_eq!(metadata.used_bytes(), 32);

        // Purging `target` immediately evicts it without touching `unrelated`.
        assert_eq!(metadata.purge(target).unwrap(), 1);
        assert_eq!(metadata.purge_generation(), 1);
        assert!(!metadata.contains(target));
        assert!(metadata.get(target).is_none());
        assert!(metadata.contains(unrelated));
        assert_eq!(metadata.used_bytes(), 16);

        // An in-flight decode paused when `purge` runs must fail with `DirectoryError::Purged`
        // and must not re-intern the purged directory.
        let (entered_tx, entered_rx) = oneshot::channel();
        let (resume_tx, resume_rx) = oneshot::channel();
        let mut resolving = Box::pin(metadata.resolve(target, move || async move {
            let _ = entered_tx.send(());
            let _ = resume_rx.await;
            Ok((b"stale-decode".to_vec(), 16))
        }));
        tokio::select! {
            ready = entered_rx => ready.unwrap(),
            _ = &mut resolving => panic!("directory decode escaped gate"),
        }
        assert_eq!(metadata.purge(target).unwrap(), 2);
        resume_tx.send(()).unwrap();
        let err = resolving.await.unwrap_err();
        assert!(matches!(err, DirectoryError::Purged { generation: 2 }));
        assert!(matches!(err.into_view_error(), ViewError::Denied));
        assert!(!metadata.contains(target));
        assert!(metadata.get(target).is_none());
        assert_eq!(metadata.used_bytes(), 16);

        // A fresh post-purge resolution succeeds cleanly.
        let fresh = metadata
            .resolve(target, || async { Ok((b"fresh-dir".to_vec(), 16)) })
            .await
            .unwrap();
        assert_eq!(fresh.as_slice(), b"fresh-dir");
        assert!(metadata.contains(target));
    })
    .await
    .unwrap();
}
