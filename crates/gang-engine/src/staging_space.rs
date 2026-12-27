#![cfg(target_os = "linux")]

use std::fs;
use std::os::unix::fs::MetadataExt as _;
use std::path::Path;

use bytes::Bytes;
use gang_cas::{DiskCas, ScratchLedger, Tiered};
use gang_reapi::build::bazel::remote::execution::v2 as reapi;
use gang_reapi::leadingterm::gang::worker::v1 as worker_proto;
use gang_reapi::to_proto;
use gang_testkit::{MemoryContentStore, TestResult};
use gang_types::NonZeroBytes;
use prost::Message as _;
use vfs_store::BlockingScope;

use crate::worker_staging::{DirectoryCache, StageConfig, stage_attempt_in_worker};

const CAS: &str = "/mnt/vfs-probe-cas";
const SCRATCH: &str = "/mnt/vfs-probe-scratch";
const ATTEMPT: &str = "attempt";

async fn probe(budget: u64, resident: bool) -> TestResult {
    let cas_root = Path::new(CAS);
    let scratch = Path::new(SCRATCH);
    let attempt = scratch.join(ATTEMPT);
    let work = attempt.join("work");
    assert!(!rustix::process::getuid().is_root());
    assert!(!rustix::process::geteuid().is_root());
    assert_ne!(fs::metadata(cas_root)?.dev(), fs::metadata(scratch)?.dev());
    assert!(work.is_dir() && attempt.join("tmp").is_dir());
    assert!(!work.join("input").exists());

    let ledger = ScratchLedger::new(scratch.to_path_buf());
    let disk = DiskCas::open(cas_root, budget, ledger.clone()).await?;
    let slow = MemoryContentStore::new();
    let payload = Bytes::from(vec![b'x'; 128]);
    let digest = slow.insert(payload.clone());
    let directory = reapi::Directory {
        files: vec![reapi::FileNode {
            name: "input".into(),
            digest: Some(to_proto(&digest)?),
            ..Default::default()
        }],
        ..Default::default()
    };
    let root = slow.insert(Bytes::from(directory.encode_to_vec()));
    let command = reapi::Command {
        arguments: vec!["true".into()],
        ..Default::default()
    };
    let command_digest = slow.insert(Bytes::from(command.encode_to_vec()));
    let action = reapi::Action {
        command_digest: Some(to_proto(&command_digest)?),
        input_root_digest: Some(to_proto(&root)?),
        ..Default::default()
    };
    let action_digest = slow.insert(Bytes::from(action.encode_to_vec()));
    let assign = worker_proto::Assign {
        attempt: ATTEMPT.into(),
        action_digest: Some(to_proto(&action_digest)?),
        action: Some(Bytes::from(action.encode_to_vec())),
        command: Some(Bytes::from(command.encode_to_vec())),
        ..Default::default()
    };
    let reservation = ledger
        .try_admit(0)
        .map_err(|_| "scratch admission failed")?;
    let tiered = Tiered::new(disk.clone(), slow).for_attempt(reservation.quota());
    let blocking = BlockingScope::new();
    let before = rustix::fs::statvfs(scratch)?;
    assert_eq!(before.f_frsize, 4096, "scratch filesystem block size");
    assert_eq!(
        before.f_bavail, 1,
        "scratch must have exactly one available block"
    );

    let staged = stage_attempt_in_worker(
        &assign,
        scratch,
        &tiered,
        None,
        &DirectoryCache::new(NonZeroBytes::mib(1)),
        None,
        None,
        &StageConfig::default(),
        &blocking,
    )
    .await?;
    let input = staged.work_dir().join("input");
    assert_eq!(fs::read(&input)?, payload);
    assert_eq!(
        fs::metadata(&input)?.blocks(),
        8,
        "one 4096-byte data block"
    );
    assert_eq!(disk.pin_attempt(digest, false).is_some(), resident);
    assert_eq!(staged.pin_count(), usize::from(resident));
    let during = rustix::fs::statvfs(scratch)?;
    assert_eq!(during.f_bavail, 0);
    assert_eq!(during.f_favail + 1, before.f_favail);

    drop(staged);
    blocking.cancel_and_join().await;
    tiered.drain_attempt().await;
    fs::remove_file(input)?;
    let after = rustix::fs::statvfs(scratch)?;
    assert_eq!(after.f_bavail, before.f_bavail);
    assert_eq!(after.f_favail, before.f_favail);
    fs::remove_dir_all(attempt)?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires the dedicated vfs_linux_vm lane"]
async fn eager_oversized_bypass_one_scratch_block() -> TestResult {
    probe(16, false).await
}

#[tokio::test]
#[ignore = "requires the dedicated vfs_linux_vm lane"]
async fn eager_resident_cross_device_one_scratch_block() -> TestResult {
    probe(1024, true).await
}
