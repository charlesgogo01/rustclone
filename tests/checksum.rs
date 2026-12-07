use rustclone::{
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
                checkfile: Some("md5".into()),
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
        sum_checks: true,
        ..Default::default()
    }
}
const GOOD: &str = "755f85c2723bb39381c7379a604160d8";

#[tokio::test]
async fn checksum_expectations_survive_sum_removal_restart_and_failed_task_retry()
-> anyhow::Result<()> {
    let root = tempdir()?;
    let target = root.path().join("target");
    std::fs::create_dir(&target)?;
    let sums = root.path().join("MD5SUMS");
    let mut contents = String::new();
    for n in 0..130 {
        let key = format!("file-{n:03}");
        contents += &format!("{GOOD}  {key}\n");
        if n != 0 {
            std::fs::write(target.join(&key), b"good")?;
        }
    }
    std::fs::write(target.join("file-001"), b"evil")?;
    std::fs::write(&sums, contents)?;
    let config = config();
    let path = root.path().join("queue.db");
    let queue = Arc::new(Queue::open(&path, 1000, 1)?);
    let job = manifest::submit(
        queue.clone(),
        config,
        sums.to_str().unwrap(),
        target.to_str().unwrap(),
        Mode::Check,
    )
    .await?;
    assert_eq!(job.tasks, 130);
    assert!(
        queue
            .claim_capabilities(
                0,
                WorkerFeatures {
                    sum_checks: false,
                    ..worker()
                }
            )?
            .is_none()
    );
    std::fs::remove_file(sums)?;
    drop(queue);
    let queue = Queue::open(&path, 1000, 1)?;
    let mut categories = Vec::new();
    while let Some(lease) = queue.claim_capabilities(0, worker())? {
        assert_eq!(lease.task.expected_sum.as_deref(), Some(GOOD));
        let outcome =
            moving::execute_outcome(&Config::default(), &lease.task, None, None, None).await?;
        let result = outcome.check_result.as_ref().unwrap();
        categories.push(result.category);
        queue.finish_outcome(
            lease.task_id,
            &lease.token,
            result.message.as_deref(),
            &outcome,
            1,
        )?;
    }
    assert_eq!(
        categories.iter().filter(|c| **c == Category::Match).count(),
        128
    );
    assert!(categories.contains(&Category::Differ));
    assert!(categories.contains(&Category::MissingOnDst));
    queue.retry(&job.job_id)?;
    for n in [0, 1] {
        std::fs::write(target.join(format!("file-{n:03}")), b"good")?;
    }
    while let Some(lease) = queue.claim_capabilities(0, worker())? {
        let outcome =
            moving::execute_outcome(&Config::default(), &lease.task, None, None, None).await?;
        assert_eq!(
            outcome.check_result.as_ref().unwrap().category,
            Category::Match
        );
        queue.finish_outcome(lease.task_id, &lease.token, None, &outcome, 1)?;
    }
    assert_eq!(queue.status(&job.job_id)?.state, "succeeded");
    assert_eq!(queue.check_page(&job.job_id, 0, None)?.entries.len(), 130);
    Ok(())
}

#[tokio::test]
async fn sum_inside_destination_first_duplicate_and_unsafe_missing_names_are_read_only()
-> anyhow::Result<()> {
    let root = tempdir()?;
    let target = root.path().join("target");
    std::fs::create_dir(&target)?;
    let sums = target.join("MD5SUMS");
    std::fs::write(target.join("file"), b"good")?;
    std::fs::write(root.path().join("outside"), b"private")?;
    std::fs::write(
        &sums,
        format!("{GOOD}  file\nbad  file\n{GOOD}  ../outside\nmalformed line\n"),
    )?;
    let plan = engine::plan(
        &config(),
        sums.to_str().unwrap(),
        target.to_str().unwrap(),
        Mode::Check,
    )
    .await?;
    let mut results = Vec::new();
    for task in &plan.tasks {
        let result = moving::execute_outcome(&Config::default(), task, None, None, None)
            .await?
            .check_result
            .unwrap();
        results.push((task.object.key.clone(), result.category));
    }
    assert!(results.contains(&("file".into(), Category::Match)));
    assert!(results.contains(&("../outside".into(), Category::MissingOnDst)));
    assert!(results.contains(&("MD5SUMS".into(), Category::MissingOnSrc)));
    assert_eq!(std::fs::read(root.path().join("outside"))?, b"private");
    Ok(())
}

#[tokio::test]
async fn late_sum_parse_failure_cancels_all_unpublished_staged_rows() -> anyhow::Result<()> {
    let root = tempdir()?;
    let target = root.path().join("target");
    std::fs::create_dir(&target)?;
    let sums = root.path().join("MD5SUMS");
    let mut bytes = String::new();
    for n in 0..300 {
        bytes += &format!("{GOOD}  file-{n}\n");
    }
    let mut bytes = bytes.into_bytes();
    bytes.extend_from_slice(&[255, b'\n']);
    std::fs::write(&sums, bytes)?;
    let queue = Arc::new(Queue::open(&root.path().join("queue.db"), 1000, 1)?);
    assert!(
        manifest::submit(
            queue.clone(),
            config(),
            sums.to_str().unwrap(),
            target.to_str().unwrap(),
            Mode::Check
        )
        .await
        .is_err()
    );
    assert!(queue.claim_capabilities(0, worker())?.is_none());
    std::fs::write(&sums, format!("{GOOD}  file\n"))?;
    assert!(
        manifest::submit(
            queue.clone(),
            config(),
            sums.to_str().unwrap(),
            target.to_str().unwrap(),
            Mode::Check
        )
        .await
        .is_ok()
    );
    Ok(())
}

#[tokio::test]
async fn extended_sum_algorithms_are_frozen_persisted_and_isolated_from_legacy_sum_workers()
-> anyhow::Result<()> {
    let root = tempdir()?;
    let target = root.path().join("target");
    std::fs::create_dir(&target)?;
    std::fs::write(target.join("file"), b"good")?;
    for algorithm in rustclone::listing::Hash::ALL
        .into_iter()
        .filter(|h| h.extended())
    {
        let mut state = algorithm.start();
        state.update(b"good");
        let expected = hex::encode(state.finish());
        let sum = root.path().join("SUMS");
        std::fs::write(&sum, format!("{expected}  file\n"))?;
        let mut cfg = config();
        cfg.transfer.extended_hashes = true;
        cfg.transfer.check.as_mut().unwrap().checkfile = Some(algorithm.name().into());
        let plan = engine::plan(
            &cfg,
            sum.to_str().unwrap(),
            target.to_str().unwrap(),
            Mode::Check,
        )
        .await?;
        let db = root.path().join(format!("{}.db", algorithm.name()));
        let q = Queue::open(&db, 1000, 3)?;
        let id = q.submit(&cfg, &plan)?;
        assert!(q.claim_capabilities(0, worker())?.is_none());
        let mut extended = worker();
        extended.extended_hashes = true;
        let task = q.claim_capabilities(0, extended)?.unwrap();
        assert!(task.task.transfer.extended_hashes);
        assert_eq!(task.task.expected_sum.as_deref(), Some(expected.as_str()));
        drop(q);
        std::fs::remove_file(&sum)?;
        let q = Queue::open(&db, 1000, 3)?;
        let recovered = q.claim_capabilities(1001, extended)?.unwrap();
        let outcome =
            moving::execute_outcome(&Config::default(), &recovered.task, None, None, None).await?;
        assert_eq!(
            outcome.check_result.as_ref().unwrap().category,
            Category::Match
        );
        assert!(q.finish_outcome(recovered.task_id, &recovered.token, None, &outcome, 1002)?);
        assert_eq!(q.status(&id)?.state, "succeeded");
    }
    let mut invalid = config();
    invalid.transfer.check.as_mut().unwrap().checkfile = Some("sha512".into());
    let sum = root.path().join("invalid");
    std::fs::write(&sum, "A  file\n")?;
    assert!(
        engine::plan(
            &invalid,
            sum.to_str().unwrap(),
            target.to_str().unwrap(),
            Mode::Check
        )
        .await
        .is_err()
    );
    Ok(())
}
