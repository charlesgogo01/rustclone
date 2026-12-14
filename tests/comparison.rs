use rustclone::{comparison::Spec, engine, model::*, moving, queue::Queue, storage::Config};
use tempfile::tempdir;
fn files() -> anyhow::Result<(tempfile::TempDir, std::path::PathBuf, std::path::PathBuf)> {
    let root = tempdir()?;
    let src = root.path().join("source");
    let dst = root.path().join("target");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(&dst)?;
    std::fs::write(src.join("file"), b"good")?;
    std::fs::write(dst.join("file"), b"evil")?;
    Ok((root, src, dst))
}
#[tokio::test]
async fn skip_priorities_forced_writes_and_check_size_only() -> anyhow::Result<()> {
    for (flags, expected) in [
        (
            Spec {
                ignore_existing: true,
                ..Default::default()
            },
            b"evil",
        ),
        (
            Spec {
                size_only: true,
                ..Default::default()
            },
            b"evil",
        ),
        (
            Spec {
                ignore_times: true,
                size_only: true,
                ..Default::default()
            },
            b"good",
        ),
        (
            Spec {
                ignore_existing: true,
                ignore_times: true,
                size_only: true,
                ..Default::default()
            },
            b"evil",
        ),
    ] {
        let (_forced_root, forced_source, forced_target) = files()?;
        std::fs::write(forced_target.join("file"), b"good")?;
        let old = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1);
        std::fs::File::options()
            .write(true)
            .open(forced_target.join("file"))?
            .set_times(std::fs::FileTimes::new().set_modified(old))?;
        let forced = Config {
            transfer: Spec {
                ignore_times: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let forced_plan = engine::plan(
            &forced,
            forced_source.to_str().unwrap(),
            forced_target.to_str().unwrap(),
            Mode::Copy,
        )
        .await?;
        engine::run(&Config::default(), &forced_plan, 1).await?;
        assert_ne!(
            std::fs::metadata(forced_target.join("file"))?.modified()?,
            old,
            "ignore-times must rewrite identical contents"
        );
        let (_root, src, dst) = files()?;
        let config = Config {
            transfer: flags,
            ..Default::default()
        };
        let plan = engine::plan(
            &config,
            src.to_str().unwrap(),
            dst.to_str().unwrap(),
            Mode::Copy,
        )
        .await?;
        let worker = Config::default();
        assert_eq!(worker.fingerprint()?, config.fingerprint()?);
        engine::run(&worker, &plan, 1).await?;
        assert_eq!(std::fs::read(dst.join("file"))?, expected);
    }
    let (_root, src, dst) = files()?;
    let config = Config {
        transfer: Spec {
            size_only: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Check,
    )
    .await?;
    engine::run(&Config::default(), &plan, 1).await?;
    std::fs::write(dst.join("file"), b"larger")?;
    assert!(engine::run(&config, &plan, 1).await.is_err());
    Ok(())
}
#[tokio::test]
async fn ignored_moves_retain_sources_and_size_only_moves_use_weak_proofs() -> anyhow::Result<()> {
    let (_root, src, dst) = files()?;
    let config = Config {
        transfer: Spec {
            ignore_existing: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Move,
    )
    .await?;
    engine::run(&config, &plan, 1).await?;
    assert_eq!(std::fs::read(src.join("file"))?, b"good");
    assert_eq!(std::fs::read(dst.join("file"))?, b"evil");
    let config = Config {
        transfer: Spec {
            size_only: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Move,
    )
    .await?;
    let proof =
        moving::execute_outcome(&Config::default(), &plan.tasks[0], None, None, None).await?;
    assert!(proof.skipped && proof.receipt.is_none() && proof.comparison_receipt.is_some());
    let mut remove = plan.tasks[0].clone();
    remove.action = Action::RemoveSource;
    assert!(
        moving::execute_outcome(&config, &remove, None, None, None)
            .await
            .is_err()
    );
    std::fs::write(dst.join("file"), b"changed-size")?;
    assert!(
        moving::execute_outcome(
            &config,
            &remove,
            None,
            proof.comparison_receipt.as_ref(),
            None
        )
        .await
        .is_err()
    );
    assert!(src.join("file").exists());
    Ok(())
}
#[tokio::test]
async fn persisted_comparison_proofs_and_skips_survive_reclaim_without_legacy_leases()
-> anyhow::Result<()> {
    let (root, src, dst) = files()?;
    let config = Config {
        transfer: Spec {
            size_only: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Move,
    )
    .await?;
    let db = root.path().join("queue.db");
    let q = Queue::open(&db, 1000, 3)?;
    let id = q.submit(&config, &plan)?;
    assert!(q.claim_features(0, true, true, true)?.is_none());
    let lease = q.claim_supported(0, true, true, true, true)?.unwrap();
    let outcome =
        moving::execute_outcome(&Config::default(), &lease.task, None, None, None).await?;
    assert!(
        q.finish_verified(lease.task_id, &lease.token, None, None, 1)
            .is_err()
    );
    let mut invalid = outcome.clone();
    invalid
        .comparison_receipt
        .as_mut()
        .unwrap()
        .destination
        .size += 1;
    assert!(
        q.finish_outcome(lease.task_id, &lease.token, None, &invalid, 1)
            .is_err()
    );
    assert!(q.finish_outcome(lease.task_id, &lease.token, None, &outcome, 1)?);
    assert!(!q.finish_outcome(lease.task_id, &lease.token, None, &outcome, 2)?);
    assert_eq!(q.status(&id)?.skipped, 1);
    drop(q);
    let q = Queue::open(&db, 1000, 3)?;
    assert!(q.claim_with(2, true, true)?.is_none());
    let remove = q.claim_supported(2, true, true, true, true)?.unwrap();
    assert!(remove.receipt.is_none() && remove.comparison_receipt.is_some());
    moving::execute_outcome(
        &Config::default(),
        &remove.task,
        None,
        remove.comparison_receipt.as_ref(),
        None,
    )
    .await?;
    assert!(!src.join("file").exists());
    assert_eq!(std::fs::read(dst.join("file"))?, b"evil");
    drop(q);
    let q = Queue::open(&db, 1000, 3)?;
    let reclaimed = q.claim_supported(1003, true, true, true, true)?.unwrap();
    assert_ne!(reclaimed.token, remove.token);
    let outcome = moving::execute_outcome(
        &Config::default(),
        &reclaimed.task,
        None,
        reclaimed.comparison_receipt.as_ref(),
        None,
    )
    .await?;
    assert!(q.finish_outcome(reclaimed.task_id, &reclaimed.token, None, &outcome, 1004)?);
    assert_eq!(q.status(&id)?.state, "succeeded");
    Ok(())
}
#[tokio::test]
async fn ignored_move_completion_never_creates_source_removal_and_failure_keeps_phase_barrier()
-> anyhow::Result<()> {
    let (root, src, dst) = files()?;
    let config = Config {
        transfer: Spec {
            ignore_existing: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Move,
    )
    .await?;
    let q = Queue::open(&root.path().join("queue.db"), 1000, 3)?;
    let id = q.submit(&config, &plan)?;
    let task = q.claim_supported(0, true, true, true, true)?.unwrap();
    let outcome = moving::execute_outcome(&config, &task.task, None, None, None).await?;
    assert!(q.finish_outcome(task.task_id, &task.token, None, &outcome, 1)?);
    assert!(q.claim_supported(2, true, true, true, true)?.is_none());
    assert_eq!(q.status(&id)?.state, "succeeded");
    assert_eq!(q.status(&id)?.skipped, 1);
    assert!(src.join("file").exists());
    std::fs::write(src.join("other"), b"original")?;
    let config = Config {
        transfer: Spec {
            size_only: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Move,
    )
    .await?;
    std::fs::write(src.join("other"), b"modified source")?;
    assert!(engine::run(&config, &plan, 1).await.is_err());
    assert!(src.join("file").exists() && src.join("other").exists());
    let mut fake = plan.tasks[0].clone();
    fake.transfer = Default::default();
    let mut invalid = plan.clone();
    invalid.tasks = vec![fake];
    assert!(q.submit(&config, &invalid).is_err());
    Ok(())
}

fn stamp(path: &std::path::Path, seconds: u64) -> anyhow::Result<()> {
    std::fs::OpenOptions::new()
        .write(true)
        .open(path)?
        .set_times(
            std::fs::FileTimes::new()
                .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(seconds)),
        )?;
    Ok(())
}
#[tokio::test]
async fn update_moves_preserve_newer_different_size_targets_with_durable_distinct_proofs()
-> anyhow::Result<()> {
    use rustclone::comparison::Reason;
    let (root, src, dst) = files()?;
    std::fs::write(dst.join("file"), b"newer and a different size")?;
    stamp(&src.join("file"), 1_700_000_000)?;
    stamp(&dst.join("file"), 1_700_000_100)?;
    let config = Config {
        transfer: Spec {
            update: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Move,
    )
    .await?;
    assert_eq!(
        plan.transfer.update_comparison.as_ref().unwrap().window_ns,
        1
    );
    let q = Queue::open(&root.path().join("queue.db"), 1000, 3)?;
    let id = q.submit(&config, &plan)?;
    assert!(
        q.claim_supported(0, true, true, true, true)?.is_none(),
        "a v0.15-capable Worker must not lease update tasks"
    );
    let lease = q.claim_policies(0, true, true, true, true, true)?.unwrap();
    let outcome =
        moving::execute_outcome(&Config::default(), &lease.task, None, None, None).await?;
    assert!(outcome.skipped && outcome.receipt.is_none());
    let proof = outcome.comparison_receipt.as_ref().unwrap();
    assert_eq!(proof.reason, Reason::UpdateNewer);
    assert_ne!(proof.destination.size, lease.task.object.size);
    let mut invalid = outcome.clone();
    invalid.comparison_receipt.as_mut().unwrap().reason = Reason::SizeOnly;
    assert!(
        q.finish_outcome(lease.task_id, &lease.token, None, &invalid, 1)
            .is_err()
    );
    invalid.comparison_receipt.as_mut().unwrap().reason = Reason::UpdateSameTime;
    assert!(
        q.finish_outcome(lease.task_id, &lease.token, None, &invalid, 1)
            .is_err()
    );
    assert!(q.finish_outcome(lease.task_id, &lease.token, None, &outcome, 1)?);
    drop(q);
    let q = Queue::open(&root.path().join("queue.db"), 1000, 3)?;
    let remove = q.claim_policies(2, true, true, true, true, true)?.unwrap();
    assert_eq!(
        remove.comparison_receipt.as_ref().unwrap().reason,
        Reason::UpdateNewer
    );
    assert!(q.claim_supported(1003, true, true, true, true)?.is_none());
    let reclaimed = q
        .claim_policies(1003, true, true, true, true, true)?
        .unwrap();
    let result = moving::execute_outcome(
        &Config::default(),
        &reclaimed.task,
        None,
        reclaimed.comparison_receipt.as_ref(),
        None,
    )
    .await?;
    assert!(q.finish_outcome(reclaimed.task_id, &reclaimed.token, None, &result, 1004)?);
    assert_eq!(q.status(&id)?.skipped, 1);
    assert!(!src.join("file").exists());
    assert_eq!(
        std::fs::read(dst.join("file"))?,
        b"newer and a different size"
    );
    Ok(())
}
#[tokio::test]
async fn update_equal_time_weakness_and_local_timestamp_repair_follow_selected_policy()
-> anyhow::Result<()> {
    use rustclone::comparison::Reason;
    let (_root, src, dst) = files()?;
    let config = Config {
        transfer: Spec {
            update: true,
            ..Default::default()
        },
        ..Default::default()
    };
    stamp(&src.join("file"), 1_700_000_100)?;
    stamp(&dst.join("file"), 1_700_000_100)?;
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Move,
    )
    .await?;
    let result =
        moving::execute_outcome(&Config::default(), &plan.tasks[0], None, None, None).await?;
    assert_eq!(
        result.comparison_receipt.as_ref().unwrap().reason,
        Reason::UpdateSameTime
    );
    std::fs::write(dst.join("file"), b"changed size")?;
    let mut remove = plan.tasks[0].clone();
    remove.action = Action::RemoveSource;
    assert!(
        moving::execute_outcome(
            &config,
            &remove,
            None,
            result.comparison_receipt.as_ref(),
            None
        )
        .await
        .is_err()
    );
    assert!(src.join("file").exists());
    std::fs::write(dst.join("file"), b"good")?;
    stamp(&dst.join("file"), 1_700_000_000)?;
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Copy,
    )
    .await?;
    engine::run(&Config::default(), &plan, 1).await?;
    assert_eq!(
        std::fs::metadata(src.join("file"))?.modified()?,
        std::fs::metadata(dst.join("file"))?.modified()?
    );
    std::fs::write(dst.join("file"), b"evil")?;
    stamp(&dst.join("file"), 1_700_000_000)?;
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Copy,
    )
    .await?;
    engine::run(&Config::default(), &plan, 1).await?;
    assert_eq!(std::fs::read(dst.join("file"))?, b"good");
    assert_eq!(
        std::fs::metadata(src.join("file"))?.modified()?,
        std::fs::metadata(dst.join("file"))?.modified()?
    );
    Ok(())
}

#[tokio::test]
async fn checksum_window_precedence_and_timestamp_repairs_match_each_selected_policy()
-> anyhow::Result<()> {
    let (_root, src, dst) = files()?;
    let base = 1_700_000_000;
    for (flags, offset, expected, repair) in [
        (
            Spec {
                checksum: true,
                ..Default::default()
            },
            1,
            b"good",
            true,
        ),
        (
            Spec {
                modify_window: Some(2_000_000_000),
                ..Default::default()
            },
            1,
            b"evil",
            false,
        ),
        (
            Spec {
                update: true,
                checksum: true,
                size_only: true,
                modify_window: Some(2_000_000_000),
                ..Default::default()
            },
            1,
            b"good",
            true,
        ),
        (
            Spec {
                update: true,
                checksum: true,
                size_only: true,
                modify_window: Some(2_000_000_000),
                ..Default::default()
            },
            3,
            b"evil",
            false,
        ),
    ] {
        std::fs::write(dst.join("file"), b"evil")?;
        stamp(&src.join("file"), base)?;
        stamp(&dst.join("file"), base + offset)?;
        let config = Config {
            transfer: flags,
            ..Default::default()
        };
        let plan = engine::plan(
            &config,
            src.to_str().unwrap(),
            dst.to_str().unwrap(),
            Mode::Copy,
        )
        .await?;
        engine::run(&Config::default(), &plan, 1).await?;
        assert_eq!(std::fs::read(dst.join("file"))?, expected);
        assert_eq!(
            std::fs::metadata(dst.join("file"))?.modified()?,
            std::time::UNIX_EPOCH
                + std::time::Duration::from_secs(if repair { base } else { base + offset })
        );
    }
    // Checksum equality must leave an older existing timestamp alone; a normal
    // window comparison outside the tolerance repairs it when hashes agree.
    for checksum in [true, false] {
        std::fs::write(dst.join("file"), b"good")?;
        stamp(&src.join("file"), base + 100)?;
        stamp(&dst.join("file"), base)?;
        let config = Config {
            transfer: Spec {
                checksum,
                update: true,
                modify_window: Some(2_000_000_000),
                ..Default::default()
            },
            ..Default::default()
        };
        let plan = engine::plan(
            &config,
            src.to_str().unwrap(),
            dst.to_str().unwrap(),
            Mode::Copy,
        )
        .await?;
        engine::run(&Config::default(), &plan, 1).await?;
        assert_eq!(
            std::fs::metadata(dst.join("file"))?.modified()?,
            std::time::UNIX_EPOCH
                + std::time::Duration::from_secs(if checksum { base } else { base + 100 })
        );
    }
    Ok(())
}
#[tokio::test]
async fn checksum_without_common_hash_persists_weak_proof_and_excludes_v016_workers()
-> anyhow::Result<()> {
    use rustclone::{comparison::Reason, queue::WorkerFeatures};
    let (root, src, _) = files()?;
    let backing = root.path().join("encrypted");
    let file = root.path().join("crypt.conf");
    std::fs::write(
        &file,
        format!(
            "[vault]\ntype=crypt\nremote={}\npassword=V-07QSKI-7sI0WhYcD7QtMBpuGlYZkQS6vERAfO7UGDc8QtlYMGe0Xpr5olMBQ\n",
            backing.display()
        ),
    )?;
    let mut config = Config::load(Some(&file))?;
    let initial = engine::plan(&config, src.to_str().unwrap(), "vault:", Mode::Copy).await?;
    engine::run(&config, &initial, 1).await?;
    std::fs::write(src.join("file"), b"evil")?;
    config.transfer = Spec {
        checksum: true,
        ..Default::default()
    };
    let plan = engine::plan(&config, src.to_str().unwrap(), "vault:", Mode::Move).await?;
    assert!(
        !plan
            .transfer
            .update_comparison
            .as_ref()
            .unwrap()
            .common_hash
    );
    let db = root.path().join("queue.db");
    let q = Queue::open(&db, 1000, 3)?;
    let id = q.submit(&config, &plan)?;
    assert!(q.claim_policies(0, true, true, true, true, true)?.is_none());
    let features = WorkerFeatures {
        moves: true,
        resume: true,
        crypt: true,
        transfer: true,
        update: true,
        comparison: true,
        stored_hashes: false,
        cloud_hashes: false,
        check: false,
        check_reports: false,
        sum_checks: false,
        default_comparison: false,
        extended_hashes: false,
        obs: false,
        file_jobs: false,
        local_rename: false,
    };
    let copy = q.claim_capabilities(0, features)?.unwrap();
    let outcome = moving::execute_outcome(&config, &copy.task, None, None, None).await?;
    assert!(outcome.skipped && outcome.receipt.is_none());
    assert_eq!(
        outcome.comparison_receipt.as_ref().unwrap().reason,
        Reason::ChecksumNoHash
    );
    let mut invalid = outcome.clone();
    invalid.comparison_receipt.as_mut().unwrap().reason = Reason::WindowMatch;
    assert!(
        q.finish_outcome(copy.task_id, &copy.token, None, &invalid, 1)
            .is_err()
    );
    assert!(q.finish_outcome(copy.task_id, &copy.token, None, &outcome, 1)?);
    drop(q);
    let q = Queue::open(&db, 1000, 3)?;
    let remove = q.claim_capabilities(2, features)?.unwrap();
    let result = moving::execute_outcome(
        &config,
        &remove.task,
        None,
        remove.comparison_receipt.as_ref(),
        None,
    )
    .await?;
    assert!(q.finish_outcome(remove.task_id, &remove.token, None, &result, 3)?);
    assert!(!src.join("file").exists() && q.status(&id)?.skipped == 1);
    let restore = root.path().join("restored");
    let restore_plan =
        engine::plan(&config, "vault:", restore.to_str().unwrap(), Mode::Copy).await?;
    engine::run(&config, &restore_plan, 1).await?;
    assert_eq!(std::fs::read(restore.join("file"))?, b"good");
    Ok(())
}

#[tokio::test]
async fn stored_md5_move_receipts_reject_hidden_data_changes_and_survive_lost_removal_finish()
-> anyhow::Result<()> {
    use rustclone::{comparison::Reason, queue::WorkerFeatures};
    let (root, src, dst) = files()?;
    std::fs::write(dst.join("file"), b"good")?;
    stamp(&src.join("file"), 1_700_000_000)?;
    stamp(&dst.join("file"), 1_700_000_000)?;
    let config = Config {
        transfer: Spec {
            checksum: true,
            stored_hashes: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Move,
    )
    .await?;
    let db = root.path().join("queue.db");
    let q = Queue::open(&db, 1000, 3)?;
    let id = q.submit(&config, &plan)?;
    let mut features = WorkerFeatures {
        moves: true,
        resume: true,
        crypt: true,
        transfer: true,
        update: true,
        comparison: true,
        stored_hashes: false,
        cloud_hashes: false,
        check: false,
        check_reports: false,
        sum_checks: false,
        default_comparison: false,
        extended_hashes: false,
        obs: false,
        file_jobs: false,
        local_rename: false,
    };
    assert!(q.claim_capabilities(0, features)?.is_none());
    features.stored_hashes = true;
    let copy = q.claim_capabilities(0, features)?.unwrap();
    let result = moving::execute_outcome(&Config::default(), &copy.task, None, None, None).await?;
    let receipt = result.comparison_receipt.as_ref().unwrap();
    assert_eq!(receipt.reason, Reason::HashMatch);
    assert!(result.receipt.is_none());
    let mut invalid = result.clone();
    invalid
        .comparison_receipt
        .as_mut()
        .unwrap()
        .hash
        .as_mut()
        .unwrap()
        .destination_unchecked = true;
    assert!(
        q.finish_outcome(copy.task_id, &copy.token, None, &invalid, 1)
            .is_err()
    );
    invalid = result.clone();
    invalid
        .comparison_receipt
        .as_mut()
        .unwrap()
        .hash
        .as_mut()
        .unwrap()
        .source = Some("g".repeat(32));
    assert!(
        q.finish_outcome(copy.task_id, &copy.token, None, &invalid, 1)
            .is_err()
    );
    assert!(q.finish_outcome(copy.task_id, &copy.token, None, &result, 1)?);
    drop(q);
    let q = Queue::open(&db, 1000, 3)?;
    let remove = q.claim_capabilities(2, features)?.unwrap();
    for target in [&src, &dst] {
        std::fs::write(target.join("file"), b"evil")?;
        stamp(&target.join("file"), 1_700_000_000)?;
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
        std::fs::write(target.join("file"), b"good")?;
        stamp(&target.join("file"), 1_700_000_000)?;
    }
    moving::execute_outcome(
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
    let reclaimed = q.claim_capabilities(1003, features)?.unwrap();
    let result = moving::execute_outcome(
        &Config::default(),
        &reclaimed.task,
        None,
        reclaimed.comparison_receipt.as_ref(),
        None,
    )
    .await?;
    assert!(q.finish_outcome(reclaimed.task_id, &reclaimed.token, None, &result, 1004)?);
    assert_eq!(q.status(&id)?.state, "succeeded");
    Ok(())
}
#[tokio::test]
async fn metadata_only_local_stat_matches_store_snapshots_at_nanosecond_and_pre_epoch_times()
-> anyhow::Result<()> {
    use object_store::{ObjectStoreExt, path::Path};
    let root = tempdir()?;
    let key = " raw %2F file ";
    let file = root.path().join(key);
    std::fs::write(&file, b"contents")?;
    let config = Config::default();
    let ep = config.endpoint(root.path().to_str().unwrap(), false)?;
    for time in [
        std::time::UNIX_EPOCH - std::time::Duration::from_secs(5),
        std::time::UNIX_EPOCH + std::time::Duration::new(1_700_000_000, 123_456_789),
    ] {
        std::fs::OpenOptions::new()
            .write(true)
            .open(&file)?
            .set_times(std::fs::FileTimes::new().set_modified(time))?;
        let actual = rustclone::source::stat(&config, &ep, key, false)
            .await?
            .unwrap();
        let expected =
            rustclone::storage::snapshot(config.store(&ep)?.head(&Path::parse(key)?).await?);
        assert_eq!(
            serde_json::to_value(actual)?,
            serde_json::to_value(expected)?
        );
    }
    Ok(())
}

#[tokio::test]
async fn cloud_checksum_semantics_are_frozen_and_legacy_stored_hash_workers_cannot_claim_them()
-> anyhow::Result<()> {
    use rustclone::queue::WorkerFeatures;
    let (root, src, dst) = files()?;
    std::fs::write(dst.join("file"), b"good")?;
    let config = Config {
        transfer: Spec {
            checksum: true,
            stored_hashes: true,
            cloud_hashes: true,
            ..Default::default()
        },
        ..Default::default()
    };
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Move,
    )
    .await?;
    let db = root.path().join("queue.db");
    let q = Queue::open(&db, 1000, 3)?;
    let id = q.submit(&config, &plan)?;
    let mut features = WorkerFeatures {
        moves: true,
        resume: true,
        crypt: true,
        transfer: true,
        update: true,
        comparison: true,
        stored_hashes: true,
        cloud_hashes: false,
        check: false,
        check_reports: false,
        sum_checks: false,
        default_comparison: false,
        extended_hashes: false,
        obs: false,
        file_jobs: false,
        local_rename: false,
    };
    assert!(q.claim_capabilities(0, features)?.is_none());
    features.cloud_hashes = true;
    let copy = q.claim_capabilities(0, features)?.unwrap();
    let outcome = moving::execute_outcome(&Config::default(), &copy.task, None, None, None).await?;
    assert!(
        outcome
            .comparison_receipt
            .as_ref()
            .unwrap()
            .hash
            .as_ref()
            .unwrap()
            .cloud
    );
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
    assert!(q.finish_outcome(copy.task_id, &copy.token, None, &outcome, 1)?);
    drop(q);
    let q = Queue::open(&db, 1000, 3)?;
    features.cloud_hashes = false;
    assert!(q.claim_capabilities(2, features)?.is_none());
    features.cloud_hashes = true;
    let remove = q.claim_capabilities(2, features)?.unwrap();
    let outcome = moving::execute_outcome(
        &Config::default(),
        &remove.task,
        None,
        remove.comparison_receipt.as_ref(),
        None,
    )
    .await?;
    assert!(q.finish_outcome(remove.task_id, &remove.token, None, &outcome, 3)?);
    assert_eq!(q.status(&id)?.state, "succeeded");
    assert!(!src.join("file").exists());
    Ok(())
}
