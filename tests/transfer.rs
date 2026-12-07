use rustclone::{
    engine,
    model::{Action, Mode},
    storage::Config,
};
use tempfile::tempdir;

#[tokio::test]
async fn copy_multipart_sync_delete_after_and_strong_check() -> anyhow::Result<()> {
    let root = tempdir()?;
    let src = root.path().join("src");
    let dst = root.path().join("dst");
    std::fs::create_dir_all(src.join("目录"))?;
    std::fs::create_dir(&dst)?;
    std::fs::write(src.join("目录/空文件"), [])?;
    let data: Vec<_> = (0..10 * 1024 * 1024).map(|n| (n % 251) as u8).collect();
    std::fs::write(src.join("large.bin"), &data)?;
    std::fs::write(dst.join("extra"), "old")?;
    let config = Config::default();
    let (s, d) = (src.to_str().unwrap(), dst.to_str().unwrap());
    let plan = engine::plan(&config, s, d, Mode::Copy).await?;
    engine::run(&config, &plan, 3).await?;
    assert_eq!(std::fs::read(dst.join("large.bin"))?, data);
    assert!(dst.join("extra").exists());
    assert!(engine::plan(&config, s, d, Mode::Check).await.is_err());
    let plan = engine::plan(&config, s, d, Mode::Sync).await?;
    engine::run(&config, &plan, 3).await?;
    assert!(!dst.join("extra").exists());
    let plan = engine::plan(&config, s, d, Mode::Check).await?;
    engine::run(&config, &plan, 3).await?;
    let mut corrupt = data;
    corrupt[123] ^= 1;
    std::fs::write(dst.join("large.bin"), corrupt)?;
    assert!(engine::run(&config, &plan, 3).await.is_err());
    Ok(())
}

#[tokio::test]
async fn changed_source_blocks_sync_deletion_and_preserves_destination() -> anyhow::Result<()> {
    let root = tempdir()?;
    let src = root.path().join("s");
    let dst = root.path().join("d");
    std::fs::create_dir(&src)?;
    std::fs::create_dir(&dst)?;
    std::fs::write(src.join("file"), "first")?;
    std::fs::write(dst.join("file"), "good existing data")?;
    std::fs::write(dst.join("extra"), "keep on failure")?;
    let config = Config::default();
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Sync,
    )
    .await?;
    assert!(plan.tasks.iter().any(|t| t.action == Action::Delete));
    std::fs::write(src.join("file"), "changed source")?;
    assert!(engine::run(&config, &plan, 2).await.is_err());
    assert!(dst.join("extra").exists());
    assert_eq!(
        std::fs::read_to_string(dst.join("file"))?,
        "good existing data"
    );
    Ok(())
}

#[tokio::test]
async fn planning_does_not_create_destination_and_rejects_overlap() -> anyhow::Result<()> {
    let root = tempdir()?;
    let src = root.path().join("src");
    let dst = root.path().join("missing/child");
    std::fs::create_dir(&src)?;
    std::fs::write(src.join("a"), "a")?;
    let config = Config::default();
    let plan = engine::plan(
        &config,
        src.to_str().unwrap(),
        dst.to_str().unwrap(),
        Mode::Copy,
    )
    .await?;
    assert!(!dst.exists());
    assert!(
        engine::plan(
            &config,
            src.to_str().unwrap(),
            src.join("child").to_str().unwrap(),
            Mode::Copy
        )
        .await
        .is_err()
    );
    engine::run(&config, &plan, 1).await?;
    assert_eq!(std::fs::read_to_string(dst.join("a"))?, "a");
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn rejects_symlinks() -> anyhow::Result<()> {
    let root = tempdir()?;
    let source = root.path().join("src");
    let destination = root.path().join("dst");
    std::fs::create_dir(&source)?;
    std::os::unix::fs::symlink("/etc/passwd", source.join("escape"))?;
    assert!(
        engine::plan(
            &Config::default(),
            source.to_str().unwrap(),
            destination.to_str().unwrap(),
            Mode::Copy
        )
        .await
        .is_err()
    );
    Ok(())
}

#[test]
fn rejects_traversal_and_wrong_tos_endpoint() -> anyhow::Result<()> {
    for key in ["../x", "a/../b", "/etc", "a//b", "a\\b", "a/./b", ""] {
        assert!(
            rustclone::storage::validate_key(key, false).is_err(),
            "{key}"
        );
    }
    let config: Config = toml::from_str(
        r#"
        [remotes.tos]
        kind="tos"
        bucket="test-bucket"
        region="cn-beijing"
        endpoint="https://tos-cn-beijing.volces.com"
    "#,
    )?;
    let ep = config.endpoint("tos:data", false)?;
    assert!(config.store(&ep).is_err());
    Ok(())
}

#[tokio::test]
async fn worker_config_mismatch_is_rejected_before_writing() -> anyhow::Result<()> {
    let root = tempdir()?;
    let source = root.path().join("source");
    let destination = root.path().join("destination");
    std::fs::create_dir(&source)?;
    std::fs::write(source.join("file"), "data")?;
    let config = Config::default();
    let plan = engine::plan(
        &config,
        source.to_str().unwrap(),
        destination.to_str().unwrap(),
        Mode::Copy,
    )
    .await?;
    let different: Config =
        toml::from_str("[remotes.unused]\nkind='s3'\nbucket='different'\nregion='us-east-1'\n")?;
    assert!(engine::execute(&different, &plan.tasks[0]).await.is_err());
    assert!(!destination.exists());
    Ok(())
}

#[test]
fn endpoint_aliases_share_identity_and_oauth_refresh_preserves_config_fingerprint()
-> anyhow::Result<()> {
    let root = tempdir()?;
    let file = root.path().join("rclone.conf");
    std::fs::write(&file, "[drive]\ntype=drive\ntoken=old\n")?;
    let config: Config = toml::from_str(&format!(
        r#"
        rclone_config={:?}
        [bridges.drive]
        path="drive:"
        [remotes.a]
        kind="s3"
        bucket="bucket"
        region="one"
        endpoint="https://EXAMPLE.COM/"
        [remotes.b]
        kind="s3"
        bucket="bucket"
        region="two"
        endpoint="https://example.com"
    "#,
        file.to_str().unwrap()
    ))?;
    let a = config.endpoint("a:prefix", false)?;
    let b = config.endpoint("b:prefix", false)?;
    assert_eq!(config.identity(&a)?, config.identity(&b)?);
    let fingerprint = config.fingerprint()?;
    std::fs::write(&file, "[drive]\ntype=drive\ntoken=refreshed\n")?;
    assert_eq!(config.fingerprint()?, fingerprint);
    Ok(())
}
