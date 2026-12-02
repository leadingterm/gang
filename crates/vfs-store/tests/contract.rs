//! Runs the store contract against a real scratch directory and scripted upstream.

use std::fs::File;
use std::io;
use std::os::unix::fs::{FileExt as _, MetadataExt as _, PermissionsExt as _};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use futures::{poll, stream};
use rustix::fs::Mode;
use rustix::process::Gid;
use vfs_mount::ContentLease as _;
use vfs_store::{
    Capacity, DirectoryCache, FileLease, FilePolicy, IndexKey, ObjectKey, ObjectPath, ObjectSource,
    ObjectStream, ObjectVerifier, PartitionLayout, Quota, Store, StoreError,
};
use vfs_testkit::{Charge, QuotaLedger, Reply, ScriptedSource};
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
        Verifier(Some(self.bytes))
    }
}

struct Verifier(Option<&'static [u8]>);

impl ObjectVerifier for Verifier {
    fn update(&mut self, bytes: &[u8]) {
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
        [FIRST, SECOND].into_iter().find(|key| key.name == file)
    }

    fn file_policy(&self, _: &Key) -> FilePolicy {
        FilePolicy {
            mode: Mode::RUSR,
            timestamp: None,
        }
    }

    fn directory_mode(&self) -> Mode {
        Mode::RWXU
    }

    fn group(&self) -> Option<Gid> {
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
struct TestQuota(QuotaLedger);

impl Quota for TestQuota {
    type Charge = Charge;

    fn reserve(&self, bytes: u64) -> Result<Self::Charge, Capacity> {
        self.0.reserve(bytes).ok_or(Capacity { requested: bytes })
    }
}

impl TestQuota {
    fn new(limit: u64) -> Self {
        Self(QuotaLedger::new(limit))
    }

    fn used(&self) -> u64 {
        self.0.used()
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

fn response(bytes: &'static [u8], size: u64) -> Reply {
    Reply::Present {
        declared_size: size,
        chunks: vec![Ok(Bytes::from_static(bytes))],
    }
}

fn good(key: Key) -> Reply {
    response(key.bytes, key.byte_len())
}

fn open_store(
    source: impl IntoIterator<Item = (Key, Reply)>,
    capacity: u64,
) -> io::Result<(tempfile::TempDir, Source, Store<Layout, Source, Charge>)> {
    let root = tempfile::tempdir()?;
    let source = Source(std::sync::Arc::new(ScriptedSource::new(source)));
    let store = Store::open(File::open(root.path())?, Layout, source.clone(), capacity)?;
    Ok((root, source, store))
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
        let (_root, source, store) = open_store([(FIRST, good(FIRST))], 20).unwrap();
        let quota = TestQuota::new(20);
        let gate = source.0.gate_next(FIRST);
        let mut first = Box::pin(store.acquire(FIRST, quota.clone()));
        tokio::select! {
            () = gate.entered() => {},
            _ = &mut first => panic!("GET escaped gate"),
        }
        let mut second = Box::pin(store.acquire(FIRST, quota.clone()));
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
        let (_root, source, store) =
            open_store([(FIRST, good(FIRST)), (FIRST, good(FIRST))], 20).unwrap();
        let quota = TestQuota::new(20);
        let gate = source.0.gate_next(FIRST);
        let mut first = Box::pin(store.acquire(FIRST, quota.clone()));
        tokio::select! {
            () = gate.entered() => {},
            _ = &mut first => panic!("GET escaped gate"),
        }
        assert_eq!(quota.used(), FIRST.byte_len());
        drop(first);
        store.drain().await;
        assert_eq!(quota.used(), 0);
        assert_eq!(store.pinned_bytes(), 0);
        let lease = store.acquire(FIRST, quota.clone()).await.unwrap();
        assert_eq!(source.0.gets(&FIRST), 2);
        contents(&lease, FIRST.bytes).unwrap();
        drop(gate);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn admission_race_reuses_the_download_and_keeps_the_transient_unlinked() {
    tokio::time::timeout(DEADLINE, async {
        let (root, source, store) =
            open_store([(FIRST, good(FIRST)), (SECOND, good(SECOND))], 6).unwrap();
        let quota = TestQuota::new(20);
        let gate = source.0.gate_next(SECOND);
        let mut slower = Box::pin(store.acquire(SECOND, quota.clone()));
        tokio::select! {
            () = gate.entered() => {},
            _ = &mut slower => panic!("GET escaped gate"),
        }
        let pinned = store.acquire(FIRST, quota.clone()).await.unwrap();
        gate.release();
        let transient = slower.await.unwrap();
        assert!(!transient.is_resident());
        assert_eq!(contents(&transient, SECOND.bytes).unwrap().nlink(), 0);
        let again = store.acquire(SECOND, quota.clone()).await.unwrap();
        assert_eq!(source.0.gets(&SECOND), 1);
        assert_eq!(
            contents(&transient, SECOND.bytes).unwrap().ino(),
            contents(&again, SECOND.bytes).unwrap().ino()
        );
        assert_eq!(quota.used(), SECOND.byte_len());
        drop(transient);
        assert_eq!(quota.used(), SECOND.byte_len());
        drop(again);
        assert_eq!(quota.used(), 0);
        assert!(root.path().join("shard/first").is_file());
        assert!(!root.path().join("shard/second").exists());
        contents(&pinned, FIRST.bytes).unwrap();
        drop(pinned);
        store.drain().await;
        assert_eq!(store.pinned_bytes(), 0);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn missing_corrupt_short_and_quota_exhausted_fail_without_a_file() {
    tokio::time::timeout(DEADLINE, async {
        let (root, source, store) = open_store(
            [
                (FIRST, Reply::Missing),
                (FIRST, response(b"wrong", FIRST.byte_len())),
                (FIRST, response(b"fir", FIRST.byte_len())),
            ],
            20,
        )
        .unwrap();
        let quota = TestQuota::new(20);
        let rejected = store.acquire(FIRST, TestQuota::new(2)).await.unwrap_err();
        assert!(matches!(
            *rejected,
            StoreError::Capacity(Capacity { requested: 5 })
        ));
        assert_eq!(source.0.gets(&FIRST), 0);
        let missing = store.acquire(FIRST, quota.clone()).await.unwrap_err();
        assert!(matches!(*missing, StoreError::Missing));
        for _ in 0..2 {
            let refused = store.acquire(FIRST, quota.clone()).await.unwrap_err();
            assert!(matches!(*refused, StoreError::Corrupt));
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
async fn reopen_verifies_warm_bytes_without_an_upstream_probe() {
    tokio::time::timeout(DEADLINE, async {
        let (root, source, store) = open_store([(FIRST, good(FIRST))], 20).unwrap();
        let quota = TestQuota::new(20);
        let lease = store.acquire(FIRST, quota.clone()).await.unwrap();
        drop(lease);
        store.drain().await;
        drop(store);

        let warm =
            Store::open(File::open(root.path()).unwrap(), Layout, source.clone(), 20).unwrap();
        let lease = warm.acquire(FIRST, quota.clone()).await.unwrap();
        contents(&lease, FIRST.bytes).unwrap();
        drop(lease);
        warm.drain().await;
        drop(warm);

        let path = root.path().join("shard/first");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::write(&path, b"wrong").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o400)).unwrap();
        let final_store =
            Store::open(File::open(root.path()).unwrap(), Layout, source.clone(), 20).unwrap();
        let error = final_store.acquire(FIRST, quota).await.unwrap_err();
        assert!(matches!(*error, StoreError::Corrupt));
        assert_eq!(source.0.gets(&FIRST), 1);
        assert_eq!(final_store.pinned_bytes(), 0);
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
        let (_root, source, store) = open_store([(FIRST, good(FIRST))], 20).unwrap();
        let store = Arc::new(store);
        let metadata = DirectoryCache::new(100);
        let decode_count = Arc::new(AtomicUsize::new(0));
        let load = |id: DirectoryKey| {
            let store = Arc::clone(&store);
            let decode_count = Arc::clone(&decode_count);
            move || async move {
                let lease = store
                    .acquire(id.0, TestQuota::new(20))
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
