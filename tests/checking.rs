use rustclone::{
    checking, comparison, engine, manifest,
    model::*,
    queue::{Queue, WorkerFeatures},
    storage::Config,
};
use std::sync::Arc;
use tempfile::tempdir;

fn config(download: bool, one_way: bool) -> Config {
    Config {
        transfer: comparison::Spec {
            check: Some(checking::Spec {
                download,
                one_way,
                ..Default::default()
            }),
            ..Default::default()
        },
        ..Default::default()
    }
}
fn features() -> WorkerFeatures {
    WorkerFeatures {
        transfer: true,
        check: true,
        ..Default::default()
    }
}

#[tokio::test]
async fn check_finishes_all_paths_and_one_way_only_ignores_destination_extras() -> anyhow::Result<()>
{
    let root = tempdir()?;
    let src = root.path().join("source");
    let dst = root.path().join("target");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(&dst)?;
    std::fs::write(src.join("different"), b"good")?;
    std::fs::write(dst.join("different"), b"evil")?;
    std::fs::write(src.join("missing"), b"good")?;
    std::fs::write(dst.join("extra"), b"extra")?;
    let config = config(false, false);
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Check,
    )
    .await?;
    assert_eq!(plan.tasks.len(), 3);
    assert!(plan.tasks.iter().any(|t| t.action == Action::CheckExtra));
    let error = engine::run(&Config::default(), &plan, 1)
        .await
        .unwrap_err()
        .to_string();
    assert!(error.contains("3 check errors"), "{error}");
    for name in ["different", "missing", "extra"] {
        assert!(error.contains(name), "{error}");
    }
    let config = self::config(false, true);
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Check,
    )
    .await?;
    assert_eq!(plan.tasks.len(), 2);
    assert!(engine::run(&config, &plan, 2).await.is_err());
    std::fs::write(dst.join("different"), b"good")?;
    std::fs::write(dst.join("missing"), b"good")?;
    engine::run(&config, &plan, 2).await?;
    assert_eq!(std::fs::read(dst.join("extra"))?, b"extra");
    Ok(())
}

#[tokio::test]
async fn check_size_only_precedes_download_and_copy_policies_do_not_suppress_differences()
-> anyhow::Result<()> {
    let root = tempdir()?;
    let src = root.path().join("source");
    let dst = root.path().join("target");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(&dst)?;
    std::fs::write(src.join("file"), b"good")?;
    std::fs::write(dst.join("file"), b"evil")?;
    for download in [false, true] {
        let mut config = config(download, false);
        config.transfer.ignore_existing = true;
        config.transfer.ignore_times = true;
        config.transfer.update = true;
        let plan = engine::plan(
            &config,
            src.to_str().unwrap(),
            dst.to_str().unwrap(),
            Mode::Check,
        )
        .await?;
        assert_eq!(
            plan.transfer.check.as_ref().unwrap().hash,
            Some(checking::Hash::Md5)
        );
        assert!(engine::run(&Config::default(), &plan, 1).await.is_err());
        config.transfer.size_only = true;
        let plan = engine::plan(
            &config,
            src.to_str().unwrap(),
            dst.to_str().unwrap(),
            Mode::Check,
        )
        .await?;
        engine::run(&Config::default(), &plan, 1).await?;
        assert_eq!(std::fs::read(dst.join("file"))?, b"evil");
    }
    Ok(())
}

#[tokio::test]
async fn manifest_checks_survive_restart_reject_old_workers_and_finish_after_mismatches()
-> anyhow::Result<()> {
    let root = tempdir()?;
    let src = root.path().join("source");
    let dst = root.path().join("target");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(&dst)?;
    for n in 0..130 {
        std::fs::write(src.join(format!("file-{n:03}")), b"good")?;
    }
    std::fs::write(dst.join("extra"), b"extra")?;
    let config = config(true, false);
    let path = root.path().join("queue.db");
    let queue = Arc::new(Queue::open(&path, 1000, 1)?);
    let submitted = manifest::submit(
        queue.clone(),
        config.clone(),
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Check,
    )
    .await?;
    assert_eq!(submitted.tasks, 131);
    assert!(
        queue
            .claim_capabilities(
                0,
                WorkerFeatures {
                    transfer: true,
                    ..Default::default()
                }
            )?
            .is_none()
    );
    drop(queue);
    let queue = Queue::open(&path, 1000, 1)?;
    let mut count = 0;
    while let Some(lease) = queue.claim_capabilities(0, features())? {
        assert!(lease.task.transfer.check.as_ref().unwrap().download);
        let error = engine::execute(&Config::default(), &lease.task)
            .await
            .unwrap_err()
            .to_string();
        assert!(queue.finish(lease.task_id, &lease.token, Some(&error), 1)?);
        count += 1;
        if count < 131 {
            assert_eq!(queue.status(&submitted.job_id)?.state, "running");
        }
    }
    assert_eq!(count, 131);
    let status = queue.status(&submitted.job_id)?;
    assert_eq!(status.failed, 131);
    assert_eq!(status.pending, 0);
    assert_eq!(status.state, "failed");
    Ok(())
}

#[tokio::test]
async fn one_way_streaming_manifest_and_expired_check_lease_keep_remaining_work_runnable()
-> anyhow::Result<()> {
    let root = tempdir()?;
    let src = root.path().join("source");
    let dst = root.path().join("target");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(&dst)?;
    for name in ["a", "b"] {
        std::fs::write(src.join(name), b"good")?;
        std::fs::write(dst.join(name), b"good")?;
    }
    std::fs::write(dst.join("extra"), b"extra")?;
    let config = config(false, true);
    let queue = Arc::new(Queue::open(&root.path().join("queue.db"), 1000, 1)?);
    let submitted = manifest::submit(
        queue.clone(),
        config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Check,
    )
    .await?;
    assert_eq!(submitted.tasks, 2);
    let abandoned = queue.claim_capabilities(0, features())?.unwrap();
    let next = queue.claim_capabilities(1001, features())?.unwrap();
    assert_ne!(abandoned.task_id, next.task_id);
    engine::execute(&Config::default(), &next.task).await?;
    assert!(queue.finish(next.task_id, &next.token, None, 1002)?);
    assert!(!queue.finish(abandoned.task_id, &abandoned.token, None, 1002)?);
    let status = queue.status(&submitted.job_id)?;
    assert_eq!((status.failed, status.done, status.pending), (1, 1, 0));
    assert_eq!(status.state, "failed");
    Ok(())
}
