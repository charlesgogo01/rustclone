use rustclone::{engine, model::Mode, storage::Config};
use tempfile::tempdir;

#[tokio::test]
#[ignore = "requires upstream rclone on PATH"]
async fn bridge_copy_check_sync_native_local_to_existing_rclone_remote() -> anyhow::Result<()> {
    let root = tempdir()?;
    let src = root.path().join("src");
    let dst = root.path().join("dst");
    std::fs::create_dir(&src)?;
    std::fs::write(src.join("file[1].txt"), "hello")?;
    std::fs::write(src.join("空文件"), [])?;
    let rclone_config = root.path().join("rclone.conf");
    std::fs::write(&rclone_config, "[disk]\ntype = local\n")?;
    let config: Config = toml::from_str(&format!(
        "rclone_config = {:?}\n[bridges.legacy]\npath = {:?}\n",
        rclone_config.to_str().unwrap(),
        format!("disk:{}", dst.display())
    ))?;
    let plan = engine::plan(&config, src.to_str().unwrap(), "legacy:", Mode::Copy).await?;
    engine::run(&config, &plan, 2).await?;
    assert_eq!(std::fs::read_to_string(dst.join("file[1].txt"))?, "hello");
    std::fs::write(dst.join("extra"), "delete me")?;
    let plan = engine::plan(&config, src.to_str().unwrap(), "legacy:", Mode::Sync).await?;
    engine::run(&config, &plan, 2).await?;
    assert!(!dst.join("extra").exists());
    let plan = engine::plan(&config, src.to_str().unwrap(), "legacy:", Mode::Check).await?;
    engine::run(&config, &plan, 2).await?;
    // Never interpret a missing source as an empty sync source.
    assert!(
        engine::plan(&config, "legacy:missing", src.to_str().unwrap(), Mode::Sync)
            .await
            .is_err()
    );
    let plan = engine::plan(
        &config,
        src.join("file[1].txt").to_str().unwrap(),
        "legacy:nested/renamed.txt",
        Mode::CopyTo,
    )
    .await?;
    engine::run(&config, &plan, 1).await?;
    assert_eq!(
        std::fs::read_to_string(dst.join("nested/renamed.txt"))?,
        "hello"
    );
    let reverse = root.path().join("reverse/new-name");
    let plan = engine::plan(
        &config,
        "legacy:nested/renamed.txt",
        reverse.to_str().unwrap(),
        Mode::CopyTo,
    )
    .await?;
    engine::run(&config, &plan, 1).await?;
    assert_eq!(std::fs::read_to_string(&reverse)?, "hello");
    let check_root = root.path().join("check");
    std::fs::create_dir(&check_root)?;
    std::fs::write(check_root.join("renamed.txt"), "hello")?;
    let plan = engine::plan(
        &config,
        "legacy:nested",
        check_root.to_str().unwrap(),
        Mode::Check,
    )
    .await?;
    engine::run(&config, &plan, 1).await?;
    Ok(())
}
