use anyhow::{Context, Result, ensure};
use rustclone::{engine, model::Mode, storage::Config};
use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

fn cli(args: &[&str]) -> Result<Output> {
    Ok(Command::new(env!("CARGO_BIN_EXE_rustclone"))
        .env_remove("RCLONE_CONFIG")
        .args(args)
        .output()?)
}
fn path(p: &Path) -> &str {
    p.to_str().unwrap()
}
fn success(out: Output) -> Result<()> {
    ensure!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(())
}

#[test]
fn case_only_moveto_and_sync_keep_contents() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let old = root.join("Photo");
    let new = root.join("photo");
    fs::write(&old, b"only copy")?;
    if !new.exists() {
        return Ok(());
    }
    let dry = cli(&["moveto", path(&old), path(&new), "--dry-run"])?;
    assert!(String::from_utf8(dry.stdout)?.contains("rename_local"));
    for _ in 0..2 {
        success(cli(&["moveto", path(&old), path(&new)])?)?;
    }
    assert_eq!(
        fs::read_dir(root)?
            .next()
            .context("file was deleted")??
            .file_name(),
        "photo"
    );
    let dst = root.join("dst");
    fs::create_dir(&dst)?;
    let src = root.join("src");
    fs::create_dir(&src)?;
    fs::write(src.join("Photo"), b"only copy")?;
    fs::write(dst.join("photo"), b"only copy")?;
    for args in [vec![], vec!["--atomic-scan"], vec!["--processes", "2"]] {
        let mut cmd = vec!["sync", path(&src), path(&dst), "--size-only"];
        cmd.extend(args);
        fs::write(dst.join("extra"), b"remove")?;
        success(cli(&cmd)?)?;
        assert_eq!(fs::read(dst.join("Photo"))?, b"only copy");
        assert!(!dst.join("extra").exists());
    }
    Ok(())
}

#[tokio::test]
async fn nested_bridges_share_reservations() -> Result<()> {
    let t = tempfile::tempdir()?;
    let file = t.path().join("rclone.conf");
    fs::write(&file, "[disk]\ntype = local\n")?;
    let mut cfg = Config {
        rclone_config: Some(file),
        ..Default::default()
    };
    for (name, base) in [
        ("a", "disk:/base"),
        ("b", "disk:/base/sub"),
        ("c", "disk:/base/other"),
    ] {
        cfg.bridges.insert(
            name.into(),
            rustclone::storage::Bridge { path: base.into() },
        );
    }
    let scope = |s| cfg.endpoint(s, false);
    assert!(cfg.endpoints_overlap(&scope("a:sub")?, &scope("b:")?)?);
    assert!(!cfg.endpoints_overlap(&scope("c:")?, &scope("b:")?)?);
    assert!(
        engine::plan(&cfg, "a:sub/", "b:", Mode::Move)
            .await
            .unwrap_err()
            .to_string()
            .contains("overlap")
    );
    Ok(())
}

#[test]
fn empty_wrong_bucket_inventory_is_rejected_before_sync() -> Result<()> {
    let t = tempfile::tempdir()?;
    let p = t.path();
    let input = p.join("reports");
    fs::create_dir(&input)?;
    let config = p.join("config.toml");
    fs::write(
        &config,
        "[remotes.source]\nkind='s3'\nregion='us-east-1'\nbucket='wanted-bucket'\nunsigned=true\n",
    )?;
    let m = input.join("manifest.json");
    fs::write(
        &m,
        r#"{"sourceBucket":"other-bucket","fileFormat":"CSV","fileSchema":"Key","files":[{"key":"part.csv","size":0}]}"#,
    )?;
    fs::write(input.join("part.csv"), "")?;
    let dst = p.join("dst");
    fs::create_dir(&dst)?;
    fs::write(dst.join("keep"), "test")?;
    for extra in [vec![], vec!["--atomic-scan"], vec!["--dry-run"]] {
        let mut args = vec![
            "--config",
            path(&config),
            "--inventory-manifest",
            path(&m),
            "sync",
            "source:",
            path(&dst),
        ];
        args.extend(extra);
        let out = cli(&args)?;
        assert!(!out.status.success());
        assert_eq!(fs::read(dst.join("keep"))?, b"test");
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn streamed_local_job_records_symlink_error_without_following_link() -> Result<()> {
    let t = tempfile::tempdir()?;
    let root = t.path().join("src");
    fs::create_dir(&root)?;
    // preflight must hand back a streaming job even with an invalid directory entry.
    let cfg = Config::default();
    let outside = t.path().join("outside");
    fs::create_dir(&outside)?;
    fs::write(outside.join("secret"), b"x")?;
    std::os::unix::fs::symlink(&outside, root.join("link"))?;
    let dst = t.path().join("dst");
    let db = t.path().join("job.db");
    let out = cli(&["copy", path(&root), path(&dst), "--db", path(&db)])?;
    assert!(!out.status.success());
    assert!(!dst.join("link/secret").exists());
    let conn = rusqlite::Connection::open(db)?;
    let (state, error): (String, String) = conn.query_row(
        "SELECT state,error FROM jobs JOIN scan_errors ON job_id=id",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    assert_eq!(state, "failed");
    assert!(error.contains("symlink"));
    assert!(
        engine::plan(&cfg, path(&root), path(&dst), Mode::Copy)
            .await
            .is_err()
    );
    Ok(())
}

#[tokio::test]
async fn local_workers_leave_other_jobs_pending() -> Result<()> {
    use rustclone::queue::Queue;
    let t = tempfile::tempdir()?;
    let p = t.path();
    for name in ["old", "new"] {
        fs::create_dir(p.join(name))?;
        fs::write(p.join(name).join("item"), name)?;
    }
    for processes in ["1", "2"] {
        let db = p.join(format!("queue-{processes}.db"));
        let old = p.join(format!("old-out-{processes}"));
        let new = p.join(format!("new-out-{processes}"));
        let cfg = Config::default();
        let plan = engine::plan(&cfg, path(&p.join("old")), path(&old), Mode::Copy).await?;
        let q = Queue::open(&db, 30_000, 3)?;
        let job = q.submit(&cfg, &plan)?;
        success(cli(&[
            "copy",
            path(&p.join("new")),
            path(&new),
            "--db",
            path(&db),
            "--processes",
            processes,
        ])?)?;
        assert_eq!(fs::read(new.join("item"))?, b"new");
        assert!(!old.exists());
        assert_eq!(q.status(&job)?.pending, 1);
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn local_daemon_reports_ready_then_finishes_its_job() -> Result<()> {
    let t = tempfile::tempdir()?;
    let p = t.path();
    let src = p.join("src");
    fs::create_dir(&src)?;
    // Atomic planning leaves enough time for a premature ready marker to be consumed.
    for i in 0..320 {
        fs::write(src.join(i.to_string()), "data")?;
    }
    let db = p.join("job.db");
    let dst = p.join("dst");
    let log = p.join("log");
    let out = cli(&[
        "copy",
        path(&src),
        path(&dst),
        "--atomic-scan",
        "--daemon",
        "--db",
        path(&db),
        "--pid-file",
        path(&p.join("pid")),
        "--log-file",
        path(&log),
    ])?;
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&out.stdout)?["ready"],
        true
    );
    let conn = rusqlite::Connection::open(db)?;
    let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let state: String = conn.query_row("SELECT state FROM jobs", [], |r| r.get(0))?;
        if state == "succeeded" {
            break;
        }
        ensure!(
            matches!(state.as_str(), "planning" | "running") && std::time::Instant::now() < until,
            "daemon ended in {state}: {}",
            fs::read_to_string(&log)?
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert_eq!(dst.read_dir()?.count(), 320);
    Ok(())
}

#[tokio::test]
async fn legacy_database_cannot_execute_a_preplanned_alias_deletion() -> Result<()> {
    let t = tempfile::tempdir()?;
    let root = t.path();
    let db = root.join("old.db");
    let q = rustclone::queue::Queue::open(&db, 30_000, 3)?;
    let src = root.join("src");
    let dst = root.join("dst");
    fs::create_dir(&src)?;
    fs::create_dir(&dst)?;
    fs::write(src.join("photo"), "keep")?;
    fs::write(dst.join("Photo"), "keep")?;
    if !dst.join("photo").exists() {
        return Ok(());
    }
    let config = Config::default();
    let mut plan = engine::plan(&config, path(&src), path(&dst), Mode::Sync).await?;
    let mut bad = plan.tasks[0].clone();
    bad.action = rustclone::model::Action::Delete;
    bad.object = rustclone::source::stat(&config, &plan.destination, "Photo", false)
        .await?
        .unwrap();
    plan.tasks.push(bad);
    let old = q.submit(&config, &plan)?;
    let independent = root.join("new");
    fs::create_dir(&independent)?;
    success(cli(&[
        "copy",
        path(&independent),
        path(&root.join("out")),
        "--db",
        path(&db),
    ])?)?;
    let status = q.status(&old)?;
    assert_eq!(status.state, "failed");
    assert!(status.scan_error.unwrap().contains("deletion"));
    assert_eq!(fs::read(dst.join("Photo"))?, b"keep");
    assert!(q.retry(&old).is_err());
    Ok(())
}

#[cfg(unix)]
#[test]
fn directory_symlinks_cannot_redirect_sync_or_move() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src = temp.path().join("src");
    let real = temp.path().join("real");
    let link = temp.path().join("link");
    fs::create_dir(&src)?;
    fs::create_dir(&real)?;
    fs::write(real.join("keep"), "safe")?;
    std::os::unix::fs::symlink(&real, &link)?;
    for suffix in ["", "/", "/."] {
        let alias = format!("{}{suffix}", path(&link));
        for args in [["sync", path(&src), &alias], ["move", &alias, path(&src)]] {
            let out = cli(&args)?;
            assert!(
                !out.status.success() && String::from_utf8_lossy(&out.stderr).contains("symlink")
            );
            assert_eq!(fs::read(real.join("keep"))?, b"safe");
        }
    }
    Ok(())
}

#[test]
fn sync_rejects_overlapping_lists_and_inventory_reports() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src = temp.path().join("src");
    let dst = temp.path().join("dst");
    let lists = dst.join("lists");
    fs::create_dir(&src)?;
    fs::create_dir_all(&lists)?;
    fs::write(src.join("a"), "a")?;
    let report = lists.join("rows.csv");
    fs::write(&report, "a\n")?;
    let manifest = temp.path().join("manifest.json");
    fs::write(
        &manifest,
        r#"{"fileFormat":"CSV","fileSchema":"Key","files":[{"key":"dst/lists/rows.csv"}]}"#,
    )?;
    for opts in [
        vec!["--list-directory", path(&lists), "--list-schema", "Key"],
        vec!["--inventory-manifest", path(&manifest)],
        vec!["--inventory-manifest", path(&manifest), "--atomic-scan"],
    ] {
        let mut args = vec!["sync", path(&src), path(&dst)];
        args.extend(opts);
        let out = cli(&args)?;
        assert!(
            !out.status.success() && String::from_utf8_lossy(&out.stderr).contains("overlap"),
            "{out:?}"
        );
        assert_eq!(fs::read(&report)?, b"a\n");
        assert!(!dst.join("a").exists());
    }
    Ok(())
}

#[test]
fn raw_csv_checks_width_and_keeps_literal_keys() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src = temp.path().join("src");
    let dst = temp.path().join("dst");
    let lists = temp.path().join("lists");
    fs::create_dir(&src)?;
    fs::create_dir(&lists)?;
    let key = "a+%20";
    fs::write(src.join(key), "value")?;
    let report = lists.join("rows.csv");
    let args = [
        "copy",
        path(&src),
        path(&dst),
        "--list-directory",
        path(&lists),
        "--list-raw-keys",
        "--list-schema",
        "Key",
    ];
    fs::write(&report, "a,1\n")?;
    let out = cli(&args)?;
    let error = String::from_utf8(out.stderr)?;
    assert!(
        !out.status.success() && error.contains("column count") && !error.contains("panicked"),
        "{error}"
    );
    fs::write(&report, key)?;
    success(cli(&args)?)?;
    assert_eq!(fs::read(dst.join(key))?, b"value");
    Ok(())
}

#[test]
fn filecopy_keeps_hash_number_names_in_preview_and_workers() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let src = temp.path().join("src");
    let dst = temp.path().join("dst");
    fs::create_dir(&src)?;
    fs::write(src.join("image#123"), "pixels")?;
    let source = format!("{}/", path(&src));
    let dry = cli(&["filecopy", &source, path(&dst), "--dry-run"])?;
    assert!(dry.status.success() && String::from_utf8_lossy(&dry.stdout).contains("image#123"));
    success(cli(&["filecopy", &source, path(&dst), "--processes", "2"])?)?;
    assert_eq!(fs::read(dst.join("image#123"))?, b"pixels");
    Ok(())
}

#[test]
fn reserved_native_names_stop_sync_before_deletion_unless_excluded() -> Result<()> {
    let root = tempfile::tempdir()?;
    let src = root.path().join("src");
    let dst = root.path().join("dst");
    fs::create_dir(&src)?;
    fs::create_dir(&dst)?;
    fs::write(src.join("raw#1"), "data")?;
    fs::write(dst.join("keep"), "safe")?;
    for options in [vec![], vec!["--atomic-scan"], vec!["--dry-run"]] {
        let mut args = vec!["sync", path(&src), path(&dst)];
        args.extend(options);
        let result = cli(&args)?;
        assert!(
            !result.status.success()
                && String::from_utf8_lossy(&result.stderr)
                    .contains("reserved local source filename"),
            "{result:?}"
        );
        assert_eq!(fs::read(dst.join("keep"))?, b"safe");
    }
    success(cli(&[
        "copy",
        path(&src),
        path(&dst),
        "--exclude",
        "raw#1",
    ])?)?;
    Ok(())
}
