use rustclone::{
    engine,
    listing::{self, CatOptions, Hash, Options},
    model::Mode,
    queue::Queue,
    storage::Config,
};
use tempfile::tempdir;

#[tokio::test]
async fn file_copy_copyto_sync_and_precise_reservations() -> anyhow::Result<()> {
    let root = tempdir()?;
    let src = root.path().join("source");
    let dst = root.path().join("destination");
    std::fs::create_dir(&src)?;
    std::fs::write(src.join("selected.txt"), "chosen data")?;
    std::fs::write(src.join("not-selected.txt"), "do not copy")?;
    let config = Config::default();
    let source = src.join("selected.txt");
    let copied = engine::plan(
        &config,
        source.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Copy,
    )
    .await?;
    assert_eq!(copied.tasks.len(), 1);
    assert_eq!(
        copied.source_scope().root,
        source.canonicalize()?.to_str().unwrap()
    );
    assert!(!dst.exists());
    engine::run(&config, &copied, 1).await?;
    assert_eq!(
        std::fs::read_to_string(dst.join("selected.txt"))?,
        "chosen data"
    );
    assert!(!dst.join("not-selected.txt").exists());
    std::fs::write(dst.join("extra"), "keep")?;
    let sync = engine::plan(
        &config,
        source.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Sync,
    )
    .await?;
    assert_eq!(sync.tasks.len(), 1);
    engine::run(&config, &sync, 1).await?;
    assert!(
        dst.join("extra").exists(),
        "single source file filters destination too"
    );
    let check = engine::plan(
        &config,
        source.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Check,
    )
    .await?;
    engine::run(&config, &check, 1).await?;

    let a = engine::plan(
        &config,
        source.to_str().unwrap(),
        src.join("renamed-a.txt").to_str().unwrap(),
        Mode::CopyTo,
    )
    .await?;
    let b = engine::plan(
        &config,
        source.to_str().unwrap(),
        src.join("renamed-b.txt").to_str().unwrap(),
        Mode::CopyTo,
    )
    .await?;
    assert_eq!(a.tasks[0].target_key(), "renamed-a.txt");
    let q = Queue::open(&root.path().join("jobs.db"), 1000, 3)?;
    q.submit(&config, &a)?;
    q.submit(&config, &b)?;
    assert!(
        q.submit(&config, &a).is_err(),
        "same file must remain reserved"
    );
    let lease = q.claim(0)?.unwrap();
    assert_eq!(lease.task.target_key(), "renamed-a.txt");
    drop(q);
    let q = Queue::open(&root.path().join("jobs.db"), 1000, 3)?;
    let recovered = q.claim(1001)?.unwrap();
    assert_ne!(lease.token, recovered.token);
    assert_eq!(recovered.task.target_key(), "renamed-a.txt");
    engine::execute(&config, &recovered.task).await?;
    assert!(q.finish(recovered.task_id, &recovered.token, None, 1002)?);
    let next = q.claim(1003)?.unwrap();
    assert_eq!(next.task.target_key(), "renamed-b.txt");
    engine::execute(&config, &next.task).await?;
    assert!(q.finish(next.task_id, &next.token, None, 1004)?);
    assert_eq!(
        std::fs::read(src.join("renamed-a.txt"))?,
        std::fs::read(&source)?
    );
    assert!(
        engine::plan(
            &config,
            source.to_str().unwrap(),
            source.to_str().unwrap(),
            Mode::CopyTo
        )
        .await
        .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn copyto_directory_falls_back_and_rejects_file_to_directory_target() -> anyhow::Result<()> {
    let root = tempdir()?;
    let source = root.path().join("source");
    let dest = root.path().join("dest");
    std::fs::create_dir(&source)?;
    std::fs::write(source.join("a"), "a")?;
    let config = Config::default();
    let plan = engine::plan(
        &config,
        source.to_str().unwrap(),
        dest.to_str().unwrap(),
        Mode::CopyTo,
    )
    .await?;
    engine::run(&config, &plan, 1).await?;
    assert!(dest.join("a").exists());
    assert!(
        engine::plan(
            &config,
            source.join("a").to_str().unwrap(),
            dest.to_str().unwrap(),
            Mode::CopyTo
        )
        .await
        .is_err()
    );
    let mut legacy = serde_json::to_value(&plan.tasks[0])?;
    legacy.as_object_mut().unwrap().remove("destination_key");
    let old: rustclone::model::Task = serde_json::from_value(legacy)?;
    assert_eq!(old.target_key(), old.object.key);
    Ok(())
}

#[tokio::test]
async fn identical_files_are_not_rewritten_but_same_size_corruption_is_repaired()
-> anyhow::Result<()> {
    let root = tempdir()?;
    let src = root.path().join("src");
    let dst = root.path().join("dst");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(&dst)?;
    std::fs::write(src.join("file"), "same")?;
    std::fs::write(dst.join("file"), "same")?;
    let before = std::fs::metadata(dst.join("file"))?.modified()?;
    let config = Config::default();
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Copy,
    )
    .await?;
    engine::run(&config, &plan, 1).await?;
    assert_eq!(std::fs::metadata(dst.join("file"))?.modified()?, before);
    std::fs::write(dst.join("file"), "evil")?;
    engine::run(&config, &plan, 1).await?;
    assert_eq!(std::fs::read_to_string(dst.join("file"))?, "same");
    Ok(())
}

#[tokio::test]
async fn native_inspection_directories_hashes_stat_and_binary_ranges() -> anyhow::Result<()> {
    let root = tempdir()?;
    std::fs::create_dir_all(root.path().join("empty/deep"))?;
    std::fs::create_dir(root.path().join("nested"))?;
    std::fs::write(root.path().join("a.txt"), b"hello\0world")?;
    std::fs::write(root.path().join("nested/b.bin"), [255, 0, 12, 13])?;
    let config = Config::default();
    let input = root.path().to_str().unwrap();
    let top = listing::items(&config, input, &Options::default()).await?;
    assert_eq!(
        top.iter().map(|i| i.path.as_str()).collect::<Vec<_>>(),
        vec!["a.txt", "empty", "nested"]
    );
    assert_eq!(top.iter().filter(|i| i.is_dir).count(), 2);
    let recursive = listing::items(
        &config,
        input,
        &Options {
            recursive: true,
            ..Default::default()
        },
    )
    .await?;
    assert_eq!(recursive.len(), 5);
    let file = root.path().join("a.txt");
    let file = file.to_str().unwrap();
    let stat = listing::stat(
        &config,
        file,
        &Options {
            hashes: vec![Hash::Md5, Hash::Sha1, Hash::Sha256],
            ..Default::default()
        },
    )
    .await?;
    let stat = stat.unwrap();
    assert_eq!(stat.path, "a.txt");
    assert_eq!(stat.size, 11);
    assert_eq!(
        stat.hashes.as_ref().unwrap()["md5"],
        "838d3870873a75639041ff8940f397db"
    );
    let size = listing::size(&config, input).await?;
    assert!(
        listing::stat(
            &config,
            input,
            &Options {
                files_only: true,
                ..Default::default()
            }
        )
        .await?
        .is_none()
    );
    assert!(
        listing::stat(
            &config,
            file,
            &Options {
                dirs_only: true,
                ..Default::default()
            }
        )
        .await?
        .is_none()
    );
    assert_eq!((size.count, size.bytes), (2, 15));
    for (options, expected) in [
        (CatOptions::default(), b"hello\0world".to_vec()),
        (
            CatOptions {
                head: Some(5),
                ..Default::default()
            },
            b"hello".to_vec(),
        ),
        (
            CatOptions {
                tail: Some(5),
                ..Default::default()
            },
            b"world".to_vec(),
        ),
        (
            CatOptions {
                offset: -6,
                count: Some(3),
                ..Default::default()
            },
            b"\0wo".to_vec(),
        ),
        (
            CatOptions {
                offset: 100,
                ..Default::default()
            },
            vec![],
        ),
        (
            CatOptions {
                count: Some(0),
                ..Default::default()
            },
            vec![],
        ),
        (
            CatOptions {
                count: Some(0),
                separator: "END".into(),
                ..Default::default()
            },
            b"END".to_vec(),
        ),
    ] {
        let mut output = Vec::new();
        listing::cat(&config, file, &options, &mut output).await?;
        assert_eq!(output, expected);
    }
    let mut output = Vec::new();
    assert!(
        listing::cat(
            &config,
            file,
            &CatOptions {
                head: Some(1),
                offset: 1,
                ..Default::default()
            },
            &mut output
        )
        .await
        .is_err()
    );
    assert!(output.is_empty());
    Ok(())
}
