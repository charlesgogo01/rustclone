use crate::{model::*, queue::Queue, storage::Config};
use anyhow::Result;
use std::sync::Arc;
fn object(key: &str) -> Snapshot {
    Snapshot {
        key: key.into(),
        size: 1,
        modified: "2026-01-01T00:00:00+00:00".into(),
        etag: None,
        version: None,
    }
}
#[tokio::test]
async fn streaming_copy_claims_early_but_sync_deletion_waits_for_scan_and_copies() -> Result<()> {
    let root = tempfile::tempdir()?;
    let src = root.path().join("src");
    std::fs::create_dir(&src)?;
    let config = Config {
        streaming: true,
        ..Default::default()
    };
    let (header, _, _) = crate::engine::prepare(
        &config,
        src.to_str().unwrap(),
        root.path().join("dst").to_str().unwrap(),
        Mode::Sync,
    )
    .await?;
    let queue = Arc::new(Queue::open(&root.path().join("q.db"), 1000, 3)?);
    let mut scan = queue.begin_planning(&config, header).await?;
    let id = scan.submitted().job_id;
    scan.append(true, vec![object("first")]).await?;
    scan.append(false, vec![object("extra")]).await?;
    let lease = queue.claim(1000)?.unwrap();
    assert_eq!(lease.task.action, Action::Copy);
    queue.finish(lease.task_id, &lease.token, None, 1001)?;
    assert_eq!(queue.status(&id)?.state, "scanning");
    assert!(queue.claim(1002)?.is_none());
    scan.append(true, vec![object("last")]).await?;
    scan.finish().await?;
    let lease = queue.claim(1003)?.unwrap();
    assert_eq!(lease.task.object.key, "last");
    queue.finish(lease.task_id, &lease.token, None, 1004)?;
    let delete = queue.claim(1005)?.unwrap();
    assert_eq!(delete.task.action, Action::Delete);
    Ok(())
}
#[tokio::test]
async fn failed_stream_preserves_completed_copies_blocks_deletion_and_cannot_retry_incomplete_scan()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let src = root.path().join("src");
    std::fs::create_dir(&src)?;
    let config = Config {
        streaming: true,
        ..Default::default()
    };
    let (header, _, _) = crate::engine::prepare(
        &config,
        src.to_str().unwrap(),
        root.path().join("dst").to_str().unwrap(),
        Mode::Sync,
    )
    .await?;
    let queue = Arc::new(Queue::open(&root.path().join("q.db"), 1000, 3)?);
    let mut scan = queue.begin_planning(&config, header).await?;
    let id = scan.submitted().job_id;
    scan.append(true, vec![object("first")]).await?;
    scan.append(false, vec![object("extra")]).await?;
    let lease = queue.claim(1000)?.unwrap();
    queue.finish(lease.task_id, &lease.token, None, 1001)?;
    scan.abort_error("last list page failed").await?;
    let status = queue.status(&id)?;
    assert_eq!(status.state, "failed");
    assert_eq!(status.done, 1);
    assert!(status.scan_error.unwrap().contains("last list page"));
    assert!(queue.claim(2000)?.is_none());
    assert!(queue.retry(&id).is_err());
    Ok(())
}
#[test]
fn runtime_bounds_and_storage_fingerprint_do_not_change_with_operational_limits() -> Result<()> {
    let mut config = Config::default();
    let before = config.fingerprint()?;
    config.runtime.worker_transfers = Some(0);
    config.runtime.job_transfers = Some(32);
    assert_eq!(before, config.fingerprint()?);
    config.runtime.validate()?;
    config.runtime.worker_transfers = Some(257);
    assert!(config.runtime.validate().is_err());
    Ok(())
}
#[tokio::test]
async fn shared_job_limit_pauses_and_changes_without_interrupting_leases() -> Result<()> {
    let root = tempfile::tempdir()?;
    let src = root.path().join("src");
    std::fs::create_dir(&src)?;
    let config = Config::default();
    let (header, _, _) = crate::engine::prepare(
        &config,
        src.to_str().unwrap(),
        root.path().join("dst").to_str().unwrap(),
        Mode::Copy,
    )
    .await?;
    let mut plan = header;
    plan.tasks = (0..4)
        .map(|i| plan.object_task(object(&i.to_string()), false))
        .collect();
    let queue = Queue::open(&root.path().join("q.db"), 1000, 3)?;
    let id = queue.submit(&config, &plan)?;
    let mut limits = crate::live::Settings {
        job_transfers: Some(1),
        ..Default::default()
    };
    queue.set_live_limits(&limits)?;
    let first = queue.claim(1000)?.unwrap();
    assert!(queue.claim(1001)?.is_none());
    limits.job_transfers = Some(2);
    queue.set_live_limits(&limits)?;
    let second = queue.claim(1002)?.unwrap();
    limits.job_transfers = Some(0);
    queue.set_live_limits(&limits)?;
    assert!(queue.claim(1003)?.is_none());
    assert!(queue.heartbeat(first.task_id, &first.token, 1004)?);
    queue.finish(first.task_id, &first.token, None, 1005)?;
    queue.finish(second.task_id, &second.token, None, 1005)?;
    assert!(queue.claim(1006)?.is_none());
    limits.job_transfers = Some(3);
    queue.set_live_limits(&limits)?;
    assert!(queue.claim(1007)?.is_some());
    assert_eq!(queue.status(&id)?.concurrency_limit, Some(3));
    Ok(())
}

#[tokio::test]
async fn list_directory_preview_selects_only_named_files_without_writing_destination() -> Result<()>
{
    let root = tempfile::tempdir()?;
    let src = root.path().join("src");
    let lists = root.path().join("lists");
    let dst = root.path().join("dst");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(&lists)?;
    std::fs::write(src.join("selected"), b"yes")?;
    std::fs::write(src.join("excluded"), b"no")?;
    std::fs::write(lists.join("part.txt"), "selected\nselected\nselected\n")?;
    std::fs::write(lists.join("part2.txt"), "selected\n")?;
    let config = Config {
        list_directory: Some(crate::listdir::Spec {
            directory: lists.to_str().unwrap().into(),
            format: "keys".into(),
            schema: None,
            key_mode: "relative".into(),
            root: None,
            only_file: None,
            raw_keys: false,
            manifest_source: None,
        }),
        ..Default::default()
    };
    let plan = crate::pipeline::preview(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Copy,
    )
    .await?;
    assert_eq!(plan.tasks.len(), 1);
    assert_eq!(plan.tasks[0].object.key, "selected");
    assert_eq!(plan.bytes, 3);
    assert!(!dst.exists());
    Ok(())
}
#[tokio::test]
async fn interrupted_stream_recovery_keeps_completed_work_and_rejects_incomplete_retry()
-> Result<()> {
    let root = tempfile::tempdir()?;
    let src = root.path().join("src");
    std::fs::create_dir(&src)?;
    let config = Config {
        streaming: true,
        ..Default::default()
    };
    let (header, _, _) = crate::engine::prepare(
        &config,
        src.to_str().unwrap(),
        root.path().join("dst").to_str().unwrap(),
        Mode::Copy,
    )
    .await?;
    let queue = Arc::new(Queue::open(&root.path().join("q.db"), 1000, 3)?);
    let mut scan = queue.begin_planning(&config, header).await?;
    let id = scan.submitted().job_id;
    scan.append(true, vec![object("done"), object("pending")])
        .await?;
    let lease = queue.claim(1000)?.unwrap();
    queue.finish(lease.task_id, &lease.token, None, 1001)?;
    queue.input(&id, "part", "reading", None, 0)?;
    scan.disarm_for_test();
    drop(scan);
    queue.recover_planning()?;
    assert_eq!(queue.inputs_page(&id, "")?["inputs"][0]["state"], "failed");
    let status = queue.status(&id)?;
    assert_eq!(status.state, "failed");
    assert_eq!(status.done, 1);
    assert_eq!(status.cancelled, 1);
    assert!(status.scan_error.unwrap().contains("master stopped"));
    assert!(queue.claim(3000)?.is_none());
    assert!(queue.retry(&id).is_err());
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn local_listing_yields_before_opening_the_last_directory() -> Result<()> {
    use futures::TryStreamExt;
    let t = tempfile::tempdir()?;
    for name in ["left", "right"] {
        let dir = t.path().join(name);
        std::fs::create_dir(&dir)?;
        for i in 0..(2 * crate::manifest::BATCH) {
            std::fs::write(dir.join(i.to_string()), b"x")?;
        }
    }
    let config = Config {
        stream_local_walk: true,
        ..Default::default()
    };
    let selected = crate::source::resolve(&config, t.path().to_str().unwrap()).await?;
    let mut stream = crate::manifest::objects(&config, &selected, false, false).await?;
    let first = stream.try_next().await?.unwrap();
    let later = if first.key.starts_with("left/") {
        "right"
    } else {
        "left"
    };
    // The bounded walker is still in the first directory when this is created.
    // A materialized list would never report this later error.
    std::os::unix::fs::symlink(t.path(), t.path().join(later).join("link"))?;
    assert!(
        stream
            .try_collect::<Vec<_>>()
            .await
            .unwrap_err()
            .to_string()
            .contains("symlink")
    );
    Ok(())
}

#[tokio::test]
async fn local_destination_name_collision_fails_before_delete() -> Result<()> {
    let root = tempfile::tempdir()?;
    let src = root.path().join("src");
    let dst = root.path().join("dst");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(&dst)?;
    // Mark the volume type without creating either planned destination name.
    std::fs::write(dst.join("Probe"), "")?;
    let insensitive = dst.join("probe").exists();
    let cfg = Config::default();
    let (header, _, _) = crate::engine::prepare(
        &cfg,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Sync,
    )
    .await?;
    let q = Arc::new(Queue::open(&root.path().join("q.db"), 1000, 3)?);
    let mut scan = q.begin_planning(&cfg, header).await?;
    scan.append(true, vec![object("A"), object("other")])
        .await?;
    let res = scan.append(true, vec![object("a")]).await;
    assert_eq!(res.is_err(), insensitive);
    scan.abort().await?;
    assert!(q.claim(1000)?.is_none());
    Ok(())
}
