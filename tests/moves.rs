use rustclone::{engine, model::*, moving, queue::Queue, storage::Config};
use tempfile::tempdir;

#[tokio::test]
async fn move_names_filtering_existing_content_and_all_copy_barrier() -> anyhow::Result<()> {
    let root = tempdir()?;
    let src = root.path().join("source");
    let dst = root.path().join("target");
    std::fs::create_dir_all(src.join("nested"))?;
    std::fs::create_dir(&dst)?;
    std::fs::write(src.join("a.txt"), b"same")?;
    std::fs::write(src.join("nested/b.txt"), b"second")?;
    std::fs::write(src.join("leave.bin"), b"excluded")?;
    std::fs::write(dst.join("a.txt"), b"same")?;
    std::fs::write(dst.join("extra"), b"keep")?;
    let before = std::fs::metadata(dst.join("a.txt"))?.modified()?;
    let config = Config {
        filter: rustclone::filter::Filter::new(rustclone::filter::Spec {
            rules: vec!["+ **/".into(), "+ *.txt".into(), "- **".into()],
            ..Default::default()
        })?,
        ..Default::default()
    };
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Move,
    )
    .await?;
    assert_eq!(plan.tasks.len(), 2);
    assert!(plan.tasks.iter().all(|t| t.action == Action::MoveCopy));
    assert!(src.join("a.txt").exists());
    engine::run(&config, &plan, 2).await?;
    assert!(!src.join("a.txt").exists() && !src.join("nested/b.txt").exists());
    assert_eq!(std::fs::read(src.join("leave.bin"))?, b"excluded");
    assert_eq!(std::fs::read(dst.join("extra"))?, b"keep");
    assert_eq!(std::fs::metadata(dst.join("a.txt"))?.modified()?, before);
    let config = Config::default();
    let renamed = root.path().join("renamed/new.bin");
    let plan = engine::plan(
        &config,
        src.join("leave.bin").to_str().unwrap(),
        renamed.to_str().unwrap(),
        Mode::MoveTo,
    )
    .await?;
    assert!(!renamed.exists());
    engine::run(&config, &plan, 1).await?;
    assert!(!src.join("leave.bin").exists());
    assert_eq!(std::fs::read(renamed)?, b"excluded");
    Ok(())
}

#[tokio::test]
async fn failed_copy_prevents_all_source_removals() -> anyhow::Result<()> {
    let root = tempdir()?;
    let src = root.path().join("source");
    let dst = root.path().join("target");
    std::fs::create_dir(&src)?;
    std::fs::write(src.join("a"), b"first")?;
    std::fs::write(src.join("b"), b"second")?;
    let config = Config::default();
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Move,
    )
    .await?;
    std::fs::write(src.join("b"), b"changed source")?;
    assert!(engine::run(&config, &plan, 1).await.is_err());
    assert!(src.join("a").exists() && src.join("b").exists());
    assert_eq!(std::fs::read(dst.join("a"))?, b"first");
    Ok(())
}

#[tokio::test]
async fn source_removal_requires_proof_and_rechecks_both_contents_on_reclaim() -> anyhow::Result<()>
{
    let root = tempdir()?;
    let src = root.path().join("source");
    let dst = root.path().join("target");
    std::fs::create_dir(&src)?;
    std::fs::write(src.join("a"), b"first")?;
    let config = Config::default();
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Move,
    )
    .await?;
    let receipt = moving::execute(&config, &plan.tasks[0], None)
        .await?
        .unwrap();
    let mut remove = plan.tasks[0].clone();
    remove.action = Action::RemoveSource;
    assert!(engine::execute(&config, &remove).await.is_err());
    assert!(moving::execute(&config, &remove, None).await.is_err());
    std::fs::write(dst.join("a"), b"wrong")?;
    assert!(
        moving::execute(&config, &remove, Some(&receipt))
            .await
            .is_err()
    );
    assert!(src.join("a").exists());
    std::fs::write(dst.join("a"), b"first")?;
    let modified = std::fs::metadata(src.join("a"))?.modified()?;
    std::fs::write(src.join("a"), b"other")?;
    std::fs::File::options()
        .write(true)
        .open(src.join("a"))?
        .set_times(std::fs::FileTimes::new().set_modified(modified))?;
    assert!(
        moving::execute(&config, &remove, Some(&receipt))
            .await
            .is_err()
    );
    assert!(src.join("a").exists());
    std::fs::write(src.join("a"), b"first")?;
    std::fs::File::options()
        .write(true)
        .open(src.join("a"))?
        .set_times(std::fs::FileTimes::new().set_modified(modified))?;
    moving::execute(&config, &remove, Some(&receipt)).await?;
    assert!(!src.join("a").exists());
    moving::execute(&config, &remove, Some(&receipt)).await?;
    std::fs::write(dst.join("a"), b"wrong")?;
    assert!(
        moving::execute(&config, &remove, Some(&receipt))
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn durable_move_receipts_phase_barrier_legacy_workers_and_lost_completion()
-> anyhow::Result<()> {
    let root = tempdir()?;
    let src = root.path().join("source");
    let dst = root.path().join("target");
    std::fs::create_dir(&src)?;
    std::fs::write(src.join("a"), b"first")?;
    std::fs::write(src.join("b"), b"second")?;
    let config = Config::default();
    let path = root.path().join("queue.db");
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Move,
    )
    .await?;
    let queue = Queue::open(&path, 1000, 3)?;
    let job = queue.submit(&config, &plan)?;
    assert!(queue.claim_for(0, false)?.is_none());
    let a = queue.claim(0)?.unwrap();
    let b = queue.claim(0)?.unwrap();
    let receipt = moving::execute(&config, &a.task, None).await?.unwrap();
    assert!(queue.finish(a.task_id, &a.token, None, 1).is_err());
    assert!(
        queue
            .finish_verified(
                a.task_id,
                &a.token,
                None,
                Some(&CopyReceipt {
                    size: receipt.size,
                    sha256: "invalid".into()
                }),
                1
            )
            .is_err()
    );
    assert!(queue.finish_verified(a.task_id, &a.token, None, Some(&receipt), 1)?);
    assert!(!queue.finish_verified(a.task_id, &a.token, None, Some(&receipt), 2)?);
    assert!(
        queue.claim(2)?.is_none(),
        "source removals wait for the other copy"
    );
    let proof = moving::execute(&config, &b.task, None).await?.unwrap();
    assert!(queue.finish(
        b.task_id,
        &b.token,
        Some("copy verification temporarily unavailable"),
        3
    )?);
    assert!(
        queue.claim(4)?.is_none(),
        "pending copy retry still blocks removal"
    );
    let b = queue.claim(4000)?.unwrap();
    assert_eq!(b.task.action, Action::MoveCopy);
    assert!(queue.finish_verified(b.task_id, &b.token, None, Some(&proof), 4001)?);
    drop(queue);
    let queue = Queue::open(&path, 1000, 3)?;
    assert!(queue.claim_for(4002, false)?.is_none());
    let first = queue.claim(4002)?.unwrap();
    assert_eq!(first.task.action, Action::RemoveSource);
    assert!(first.receipt.is_some());
    moving::execute(&config, &first.task, first.receipt.as_ref()).await?;
    // Deletion succeeded, then the process died before reporting completion.
    let reclaimed = queue.claim(5003)?.unwrap();
    assert_eq!(reclaimed.task_id, first.task_id);
    assert_ne!(reclaimed.token, first.token);
    assert!(!queue.finish(first.task_id, &first.token, None, 5004)?);
    moving::execute(&config, &reclaimed.task, reclaimed.receipt.as_ref()).await?;
    assert!(queue.finish(reclaimed.task_id, &reclaimed.token, None, 5005)?);
    let last = queue.claim(5006)?.unwrap();
    moving::execute(&config, &last.task, last.receipt.as_ref()).await?;
    assert!(queue.finish(last.task_id, &last.token, None, 5007)?);
    assert_eq!(queue.status(&job)?.state, "succeeded");
    assert_eq!(queue.status(&job)?.done, 4);
    assert!(!src.join("a").exists() && !src.join("b").exists());
    Ok(())
}

#[test]
fn old_sqlite_schema_migrates_without_changing_existing_jobs() -> anyhow::Result<()> {
    let root = tempdir()?;
    let path = root.path().join("old.db");
    let old = rusqlite::Connection::open(&path)?;
    old.execute_batch("CREATE TABLE jobs(id TEXT PRIMARY KEY,plan TEXT NOT NULL,state TEXT NOT NULL);CREATE TABLE tasks(id INTEGER PRIMARY KEY,job_id TEXT NOT NULL,body TEXT NOT NULL,action TEXT NOT NULL,state TEXT NOT NULL DEFAULT 'pending',attempts INTEGER NOT NULL DEFAULT 0,token TEXT,deadline INTEGER,ready INTEGER NOT NULL DEFAULT 0,error TEXT);")?;
    drop(old);
    let _queue = Queue::open(&path, 1000, 3)?;
    let conn = rusqlite::Connection::open(&path)?;
    let columns = conn
        .prepare("PRAGMA table_info(tasks)")?
        .query_map([], |r| r.get::<_, String>(1))?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    assert_eq!(columns.iter().filter(|n| *n == "receipt").count(), 1);
    drop(_queue);
    Queue::open(&path, 1000, 3)?;
    Ok(())
}

#[tokio::test]
async fn moving_sources_are_exclusive_but_read_only_sources_can_be_shared() -> anyhow::Result<()> {
    let root = tempdir()?;
    let source = root.path().join("source");
    std::fs::create_dir(&source)?;
    std::fs::write(source.join("a"), b"data")?;
    let config = Config::default();
    let queue = Queue::open(&root.path().join("queue.db"), 1000, 3)?;
    let a = engine::plan(
        &config,
        source.to_str().unwrap(),
        root.path().join("a").to_str().unwrap(),
        Mode::Copy,
    )
    .await?;
    let b = engine::plan(
        &config,
        source.to_str().unwrap(),
        root.path().join("b").to_str().unwrap(),
        Mode::Copy,
    )
    .await?;
    let moving = engine::plan(
        &config,
        source.to_str().unwrap(),
        root.path().join("moving").to_str().unwrap(),
        Mode::Move,
    )
    .await?;
    let first = queue.submit(&config, &a)?;
    let second = queue.submit(&config, &b)?;
    assert!(queue.submit(&config, &moving).is_err());
    queue.cancel(&first, true)?;
    queue.cancel(&second, true)?;
    queue.submit(&config, &moving)?;
    assert!(queue.submit(&config, &a).is_err());
    assert!(queue.submit(&config, &b).is_err());
    Ok(())
}
