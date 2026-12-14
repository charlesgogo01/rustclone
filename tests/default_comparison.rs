use anyhow::Result;
use rustclone::{
    comparison::{Reason, Spec},
    engine,
    model::*,
    moving,
    queue::{Queue, WorkerFeatures},
    storage::Config,
};
use std::{
    path::Path,
    time::{Duration, UNIX_EPOCH},
};
use tempfile::tempdir;
fn timestamp(path: &Path, ns: u64) -> Result<()> {
    std::fs::File::open(path)?
        .set_times(std::fs::FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_nanos(ns)))?;
    Ok(())
}
fn config() -> Config {
    Config {
        transfer: Spec {
            native_default: true,
            ..Default::default()
        },
        ..Default::default()
    }
}
fn features(default_comparison: bool) -> WorkerFeatures {
    WorkerFeatures {
        moves: true,
        resume: true,
        crypt: true,
        transfer: true,
        update: true,
        comparison: true,
        stored_hashes: true,
        cloud_hashes: true,
        check: true,
        check_reports: true,
        sum_checks: true,
        default_comparison,
        extended_hashes: false,
        obs: false,
        file_jobs: false,
        local_rename: false,
    }
}
#[tokio::test]
async fn default_time_skips_different_bytes_hash_repairs_time_and_copy_preserves_time() -> Result<()>
{
    use std::os::unix::fs::MetadataExt;
    let root = tempdir()?;
    let src = root.path().join("src");
    let dst = root.path().join("dst");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(&dst)?;
    for (name, a, b, source_time, target_time) in [
        (
            "same-time",
            b"good".as_slice(),
            b"evil".as_slice(),
            1_500_000_001_123_456_789,
            1_500_000_001_123_456_789,
        ),
        (
            "same-hash",
            b"good",
            b"good",
            1_500_000_001_123_456_789,
            1_400_000_001_123_456_789,
        ),
        (
            "different-hash",
            b"good",
            b"evil",
            1_500_000_001_123_456_789,
            1_400_000_001_123_456_789,
        ),
        (
            "different-size",
            b"good",
            b"longer",
            1_500_000_001_123_456_789,
            1_500_000_001_123_456_789,
        ),
    ] {
        std::fs::write(src.join(name), a)?;
        std::fs::write(dst.join(name), b)?;
        timestamp(&src.join(name), source_time)?;
        timestamp(&dst.join(name), target_time)?;
    }
    let inode = std::fs::metadata(dst.join("same-hash"))?.ino();
    let plan = engine::plan(
        &config(),
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Copy,
    )
    .await?;
    for task in &plan.tasks {
        let out = moving::execute_outcome(&Config::default(), task, None, None, None).await?;
        if task.object.key == "same-time" || task.object.key == "same-hash" {
            assert!(out.skipped && out.receipt.is_none());
            let proof = out.comparison_receipt.as_ref().unwrap();
            proof.validate(task)?;
            assert_eq!(
                proof.reason,
                if task.object.key == "same-time" {
                    Reason::DefaultTime
                } else {
                    Reason::DefaultHash
                }
            );
        } else {
            assert!(!out.skipped && out.receipt.is_none());
        }
    }
    assert_eq!(std::fs::read(dst.join("same-time"))?, b"evil");
    assert_eq!(
        std::fs::metadata(dst.join("same-hash"))?.ino(),
        inode,
        "time repair must preserve the data inode"
    );
    for name in ["same-hash", "different-hash", "different-size"] {
        assert_eq!(std::fs::read(dst.join(name))?, b"good");
        assert_eq!(
            std::fs::metadata(dst.join(name))?.modified()?,
            std::fs::metadata(src.join(name))?.modified()?
        );
    }
    Ok(())
}
#[tokio::test]
async fn default_move_receipts_survive_restart_and_reject_changed_time_and_invalid_hash_scope()
-> Result<()> {
    for hash in [false, true] {
        let root = tempdir()?;
        let src = root.path().join("src");
        let dst = root.path().join("dst");
        std::fs::create_dir(&src)?;
        std::fs::create_dir(&dst)?;
        std::fs::write(src.join("file"), b"good")?;
        std::fs::write(dst.join("file"), if hash { b"good" } else { b"evil" })?;
        let time = 1_500_000_001_123_456_789;
        timestamp(&src.join("file"), time)?;
        timestamp(
            &dst.join("file"),
            if hash { time - 20_000_000_000 } else { time },
        )?;
        let plan = engine::plan(
            &config(),
            src.to_str().unwrap(),
            dst.to_str().unwrap(),
            Mode::Move,
        )
        .await?;
        let db = root.path().join("queue.db");
        let q = Queue::open(&db, 1000, 3)?;
        let id = q.submit(&config(), &plan)?;
        assert!(q.claim_capabilities(0, features(false))?.is_none());
        let copy = q.claim_capabilities(0, features(true))?.unwrap();
        let outcome =
            moving::execute_outcome(&Config::default(), &copy.task, None, None, None).await?;
        let mut wrong = outcome.clone();
        wrong.comparison_receipt.as_mut().unwrap().default_times = None;
        assert!(
            q.finish_outcome(copy.task_id, &copy.token, None, &wrong, 1)
                .is_err()
        );
        if hash {
            let mut wrong = outcome.clone();
            wrong
                .comparison_receipt
                .as_mut()
                .unwrap()
                .hash
                .as_mut()
                .unwrap()
                .cloud = false;
            assert!(
                q.finish_outcome(copy.task_id, &copy.token, None, &wrong, 1)
                    .is_err()
            );
        }
        assert!(q.finish_outcome(copy.task_id, &copy.token, None, &outcome, 1)?);
        drop(q);
        let q = Queue::open(&db, 1000, 3)?;
        assert!(q.claim_capabilities(2, features(false))?.is_none());
        let remove = q.claim_capabilities(2, features(true))?.unwrap();
        timestamp(&dst.join("file"), time + 1_000_000_000)?;
        assert!(
            moving::execute_outcome(
                &Config::default(),
                &remove.task,
                None,
                remove.comparison_receipt.as_ref(),
                None
            )
            .await
            .is_err()
        );
        assert!(src.join("file").exists());
        timestamp(&dst.join("file"), time)?;
        let outcome = moving::execute_outcome(
            &Config::default(),
            &remove.task,
            None,
            remove.comparison_receipt.as_ref(),
            None,
        )
        .await?;
        assert!(!src.join("file").exists());
        drop(q);
        let q = Queue::open(&db, 1000, 3)?;
        let retry = q.claim_capabilities(1003, features(true))?.unwrap();
        let recovered = moving::execute_outcome(
            &Config::default(),
            &retry.task,
            None,
            retry.comparison_receipt.as_ref(),
            None,
        )
        .await?;
        assert_eq!(outcome.skipped, recovered.skipped);
        assert!(q.finish_outcome(retry.task_id, &retry.token, None, &recovered, 1004)?);
        assert_eq!(q.status(&id)?.state, "succeeded");
    }
    Ok(())
}
