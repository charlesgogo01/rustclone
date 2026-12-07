use rustclone::{
    engine,
    filter::{Filter, Spec},
    model::{Action, Mode},
    queue::Queue,
    storage::Config,
};
use std::{collections::BTreeSet, fs};

#[tokio::test]
async fn filtered_sync_freezes_the_manifest_and_protects_excluded_targets() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let source = tmp.path().join("src");
    let dest = tmp.path().join("dst");
    fs::create_dir_all(source.join("deep"))?;
    fs::create_dir_all(dest.join("deep"))?;
    fs::write(source.join("a.txt"), b"new")?;
    fs::write(source.join("b.tmp"), b"never copy")?;
    fs::write(dest.join("extra.tmp"), b"preserve")?;
    fs::write(dest.join("extra.txt"), b"delete")?;
    fs::write(dest.join("deep/stale.txt"), b"outside traversal depth")?;
    let config = Config {
        filter: Filter::new(Spec {
            rules: vec!["+ *.txt".into(), "- /**".into()],
            max_depth: Some(1),
            ..Default::default()
        })?,
        ..Default::default()
    };
    assert_eq!(config.fingerprint()?, Config::default().fingerprint()?);
    let plan = engine::plan(
        &config,
        source.to_str().unwrap(),
        dest.to_str().unwrap(),
        Mode::Sync,
    )
    .await?;
    assert_eq!(
        plan.tasks
            .iter()
            .map(|t| (t.object.key.as_str(), t.action))
            .collect::<Vec<_>>(),
        vec![("a.txt", Action::Copy), ("extra.txt", Action::Delete)]
    );
    assert!(plan.filters.is_some());
    let db = tmp.path().join("queue.db");
    let queue = Queue::open(&db, 1000, 2)?;
    let job = queue.submit(&Config::default(), &plan)?;
    drop(queue);
    // Workers do not need the caller's filters, files, or compile options.
    let queue = Queue::open(&db, 1000, 2)?;
    let mut now = 100;
    while let Some(lease) = queue.claim(now)? {
        engine::execute(&Config::default(), &lease.task).await?;
        assert!(queue.finish(lease.task_id, &lease.token, None, now + 1)?);
        now += 10;
    }
    assert_eq!(queue.status(&job)?.state, "succeeded");
    assert_eq!(fs::read(dest.join("a.txt"))?, b"new");
    assert!(dest.join("extra.tmp").exists());
    assert!(dest.join("deep/stale.txt").exists());
    assert!(!dest.join("extra.txt").exists());
    assert!(!dest.join("b.tmp").exists());
    Ok(())
}

#[tokio::test]
async fn delete_excluded_still_obeys_depth_and_copy_failure_barrier() -> anyhow::Result<()> {
    let tmp = tempfile::tempdir()?;
    let source = tmp.path().join("src");
    let dest = tmp.path().join("dst");
    fs::create_dir(&source)?;
    fs::create_dir_all(dest.join("deep"))?;
    fs::write(source.join("a.txt"), b"stable")?;
    fs::write(dest.join("extra.tmp"), b"preserve if copy fails")?;
    fs::write(dest.join("deep/old"), b"beyond depth")?;
    let config = Config {
        filter: Filter::new(Spec {
            rules: vec!["+ *.txt".into(), "- /**".into()],
            max_depth: Some(1),
            delete_excluded: true,
            ..Default::default()
        })?,
        ..Default::default()
    };
    let plan = engine::plan(
        &config,
        source.to_str().unwrap(),
        dest.to_str().unwrap(),
        Mode::Sync,
    )
    .await?;
    assert!(
        plan.tasks
            .iter()
            .any(|t| t.action == Action::Delete && t.object.key == "extra.tmp")
    );
    assert!(!plan.tasks.iter().any(|t| t.object.key.starts_with("deep/")));
    fs::write(source.join("a.txt"), b"changed source length")?;
    assert!(engine::run(&config, &plan, 2).await.is_err());
    assert!(dest.join("extra.tmp").exists());
    assert!(dest.join("deep/old").exists());
    Ok(())
}

#[test]
fn files_from_is_exact_and_rule_reset_retains_case_and_size_behavior() -> anyhow::Result<()> {
    let f = Filter::new(Spec {
        files: Some(BTreeSet::from(["dir/a.txt".into()])),
        ..Default::default()
    })?;
    assert!(f.file("dir/a.txt", 3));
    assert!(!f.file("DIR/A.TXT", 3));
    assert!(f.directory("dir"));
    assert!(!f.directory("elsewhere"));
    let f = Filter::new(Spec {
        rules: vec!["- **".into(), "!".into(), "+ *.TXT".into(), "- /**".into()],
        ignore_case: true,
        min_size: Some(2),
        max_size: Some(4),
        ..Default::default()
    })?;
    assert!(f.file("a.txt", 2));
    assert!(!f.file("a.txt", 1));
    assert!(!f.file("a.txt", 5));
    assert!(!f.file("a.bin", 3));
    Ok(())
}

#[test]
fn resolved_age_bounds_are_inclusive_and_reject_invalid_inputs() -> anyhow::Result<()> {
    use rustclone::model::Snapshot;
    let spec = Spec {
        mod_time_from: Some("2026-01-02T03:04:05Z".into()),
        mod_time_to: Some("2026-01-03T03:04:05Z".into()),
        ..Default::default()
    };
    let filter = Filter::new(spec.clone())?;
    let object = |modified: &str| Snapshot {
        key: "file".into(),
        size: 1,
        modified: modified.into(),
        etag: None,
        version: None,
    };
    assert!(filter.object(&object("2026-01-02T03:04:05Z"))?);
    assert!(filter.object(&object("2026-01-03T04:04:05+01:00"))?);
    assert!(!filter.object(&object("2026-01-02T03:04:04.999999999Z"))?);
    assert!(!filter.object(&object("2026-01-03T03:04:05.000000001Z"))?);
    assert!(filter.object(&object("invalid")).is_err());
    assert!(filter.directory("any/nested/directory"));
    let mut reversed = spec.clone();
    reversed.mod_time_to = Some("2026-01-01T00:00:00Z".into());
    assert!(Filter::new(reversed).is_err());
    let mut invalid = spec.clone();
    invalid.mod_time_from = Some("tomorrow".into());
    assert!(Filter::new(invalid).is_err());
    let mut files = spec;
    files.files = Some(BTreeSet::new());
    assert!(Filter::new(files).is_err());
    Ok(())
}

#[tokio::test]
async fn persisted_age_and_hash_filters_select_once_for_legacy_workers() -> anyhow::Result<()> {
    use rustclone::filter::HashPartition;
    use std::time::{Duration, SystemTime};
    let temp = tempfile::tempdir()?;
    let source = temp.path().join("source");
    let dest = temp.path().join("dest");
    fs::create_dir(&source)?;
    let cutoff = SystemTime::now() - Duration::from_secs(86400);
    for i in 0..50 {
        let path = source.join(format!("file-{i}"));
        fs::write(&path, [i])?;
        fs::File::options()
            .write(true)
            .open(path)?
            .set_modified(cutoff - Duration::from_secs(100))?;
    }
    fs::write(source.join("recent"), b"new")?;
    let config = Config {
        filter: Filter::new(Spec {
            mod_time_to: Some(chrono::DateTime::<chrono::Utc>::from(cutoff).to_rfc3339()),
            hash_filter: Some(HashPartition { k: 1, n: 3 }),
            ..Default::default()
        })?,
        ..Default::default()
    };
    let plan = engine::plan(
        &config,
        source.to_str().unwrap(),
        dest.to_str().unwrap(),
        Mode::Copy,
    )
    .await?;
    assert!(!plan.tasks.is_empty() && plan.tasks.len() < 50);
    assert!(!plan.tasks.iter().any(|task| task.object.key == "recent"));
    let selected: BTreeSet<_> = plan
        .tasks
        .iter()
        .map(|task| task.object.key.clone())
        .collect();
    let db = temp.path().join("queue.db");
    let queue = Queue::open(&db, 1000, 2)?;
    let job = queue.submit(&Config::default(), &plan)?;
    drop(queue);
    let queue = Queue::open(&db, 1000, 2)?;
    // A newly eligible file must not be discovered by a restarted Worker.
    let late = source.join("late");
    fs::write(&late, b"late")?;
    fs::File::options()
        .write(true)
        .open(&late)?
        .set_modified(cutoff - Duration::from_secs(100))?;
    let mut now = 100;
    while let Some(lease) = queue.claim_for(now, false)? {
        engine::execute(&Config::default(), &lease.task).await?;
        assert!(queue.finish(lease.task_id, &lease.token, None, now + 1)?);
        now += 10;
    }
    assert_eq!(queue.status(&job)?.state, "succeeded");
    let actual: BTreeSet<_> = fs::read_dir(&dest)?
        .map(|item| item.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(actual, selected);
    Ok(())
}

#[test]
fn hash_partitions_normalize_unicode_with_go_simple_case_mapping() -> anyhow::Result<()> {
    use rustclone::filter::HashPartition;
    for (a, b) in [
        ("É.txt", "E\u{0301}.txt"),
        ("İ.txt", "i.txt"),
        ("ΟΣ.txt", "οσ.txt"),
        ("Ä.TXT", "ä.txt"),
    ] {
        let mut hits = 0;
        for k in 0..31 {
            let filter = Filter::new(Spec {
                hash_filter: Some(HashPartition { k, n: 31 }),
                ..Default::default()
            })?;
            assert_eq!(filter.file(a, 1), filter.file(b, 1), "{a} versus {b}");
            hits += usize::from(filter.file(a, 1));
        }
        assert_eq!(hits, 1);
    }
    Ok(())
}
