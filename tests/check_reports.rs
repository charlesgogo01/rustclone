use rustclone::{
    check_reports,
    checking::{self, Category},
    comparison, engine, manifest,
    model::Mode,
    moving,
    queue::{Queue, WorkerFeatures},
    storage::Config,
};
use std::sync::Arc;
use tempfile::tempdir;
fn config() -> Config {
    Config {
        transfer: comparison::Spec {
            check: Some(checking::Spec {
                reports: true,
                ..Default::default()
            }),
            ..Default::default()
        },
        ..Default::default()
    }
}
fn worker() -> WorkerFeatures {
    WorkerFeatures {
        transfer: true,
        check: true,
        check_reports: true,
        ..Default::default()
    }
}

#[tokio::test]
async fn direct_reports_classify_every_file_and_are_flushed_before_error_return()
-> anyhow::Result<()> {
    let root = tempdir()?;
    let src = root.path().join("src");
    let dst = root.path().join("dst");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(&dst)?;
    for name in ["match", "different", "missing"] {
        std::fs::write(src.join(name), b"good")?;
    }
    std::fs::write(dst.join("match"), b"good")?;
    std::fs::write(dst.join("different"), b"evil")?;
    std::fs::write(dst.join("extra"), b"extra")?;
    let config = config();
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Check,
    )
    .await?;
    let combined = root.path().join("combined");
    let matched = root.path().join("matched");
    let errors = root.path().join("errors");
    let files = check_reports::Files {
        combined: Some(combined.to_str().unwrap().into()),
        match_file: Some(matched.to_str().unwrap().into()),
        error_file: Some(errors.to_str().unwrap().into()),
        ..Default::default()
    };
    assert!(
        check_reports::run(&Config::default(), &plan, 2, &files)
            .await
            .is_err()
    );
    let mut lines: Vec<_> = std::fs::read_to_string(combined)?
        .lines()
        .map(str::to_owned)
        .collect();
    lines.sort();
    assert_eq!(lines, ["* different", "+ missing", "- extra", "= match"]);
    assert_eq!(std::fs::read_to_string(matched)?, "match\n");
    assert_eq!(std::fs::read(errors)?, b"");
    for task in &plan.tasks {
        let outcome = moving::execute_outcome(&Config::default(), task, None, None, None).await?;
        let observation = outcome.check_result.unwrap();
        observation.validate(task, observation.message.as_deref())?;
    }
    Ok(())
}

#[tokio::test]
async fn typed_reports_persist_in_bounded_pages_and_retry_invalidates_old_cursors()
-> anyhow::Result<()> {
    let root = tempdir()?;
    let src = root.path().join("src");
    let dst = root.path().join("dst");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(&dst)?;
    for n in 0..520 {
        let name = format!("file-{n:03}");
        std::fs::write(src.join(&name), b"good")?;
        std::fs::write(dst.join(&name), if n == 0 { b"evil" } else { b"good" })?;
    }
    let config = config();
    let path = root.path().join("queue.db");
    let queue = Arc::new(Queue::open(&path, 1000, 1)?);
    let submitted = manifest::submit(
        queue.clone(),
        config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Check,
    )
    .await?;
    assert!(queue.check_page(&submitted.job_id, 0, None).is_err());
    assert!(
        queue
            .claim_capabilities(
                0,
                WorkerFeatures {
                    check_reports: false,
                    ..worker()
                }
            )?
            .is_none()
    );
    while let Some(lease) = queue.claim_capabilities(0, worker())? {
        let outcome =
            moving::execute_outcome(&Config::default(), &lease.task, None, None, None).await?;
        let observation = outcome.check_result.as_ref().unwrap();
        if observation.category == Category::Differ {
            assert!(
                queue
                    .finish_outcome(lease.task_id, &lease.token, None, &outcome, 1)
                    .is_err()
            );
        }
        assert!(queue.finish_outcome(
            lease.task_id,
            &lease.token,
            observation.message.as_deref(),
            &outcome,
            1
        )?);
    }
    drop(queue);
    let queue = Queue::open(&path, 1000, 1)?;
    let first = queue.check_page(&submitted.job_id, 0, None)?;
    assert_eq!(first.entries.len(), 256);
    assert_eq!(first.generation, 0);
    let second = queue.check_page(&submitted.job_id, first.next.unwrap(), Some(0))?;
    assert_eq!(second.entries.len(), 256);
    let third = queue.check_page(&submitted.job_id, second.next.unwrap(), Some(0))?;
    assert_eq!(third.entries.len(), 8);
    assert!(third.next.is_none());
    assert_eq!(
        first
            .entries
            .iter()
            .chain(&second.entries)
            .chain(&third.entries)
            .filter(|e| e.result.category == Category::Differ)
            .count(),
        1
    );
    queue.retry(&submitted.job_id)?;
    assert!(
        queue
            .check_page(&submitted.job_id, first.next.unwrap(), Some(0))
            .unwrap_err()
            .to_string()
            .contains("generation changed")
    );
    std::fs::write(dst.join("file-000"), b"good")?;
    let lease = queue.claim_capabilities(0, worker())?.unwrap();
    let outcome =
        moving::execute_outcome(&Config::default(), &lease.task, None, None, None).await?;
    assert!(queue.finish_outcome(lease.task_id, &lease.token, None, &outcome, 1)?);
    let page = queue.check_page(&submitted.job_id, 0, None)?;
    assert_eq!(queue.status(&submitted.job_id)?.state, "succeeded");
    assert_eq!(page.generation, 1);
    assert!(
        page.entries
            .iter()
            .all(|e| e.result.category == Category::Match)
    );
    Ok(())
}

#[tokio::test]
async fn exhausted_check_leases_export_errors_and_stale_finishes_cannot_replace_them()
-> anyhow::Result<()> {
    let root = tempdir()?;
    let src = root.path().join("src");
    let dst = root.path().join("dst");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(&dst)?;
    std::fs::write(src.join("file"), b"good")?;
    let config = config();
    let queue = Arc::new(Queue::open(&root.path().join("queue.db"), 1000, 1)?);
    let submitted = manifest::submit(
        queue.clone(),
        config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Check,
    )
    .await?;
    let lease = queue.claim_capabilities(0, worker())?.unwrap();
    assert!(queue.claim_capabilities(1001, worker())?.is_none());
    let page = queue.check_page(&submitted.job_id, 0, None)?;
    assert_eq!(page.entries[0].result.category, Category::Error);
    assert_eq!(
        page.entries[0].result.message.as_deref(),
        Some("worker lease expired")
    );
    assert!(!queue.finish(lease.task_id, &lease.token, None, 1002)?);
    Ok(())
}
