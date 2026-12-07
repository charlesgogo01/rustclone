//! Filesystem copies: rsync-style single-source naming, bounded partition leases,
//! and a shared local/distributed queue. No rsync/fpsync executable is invoked.
use crate::{
    model::*,
    queue::Queue,
    source,
    storage::{self, Config},
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, clap::Args)]
#[serde(deny_unknown_fields)]
pub struct Schedule {
    /// Maximum files per claimed partition; smaller groups keep workers balanced.
    #[arg(long, default_value_t = 128)]
    pub batch_files: u32,
    /// Maximum bytes per partition; an oversized file runs alone.
    #[arg(long, default_value_t = 104857600)]
    pub batch_bytes: u64,
}
impl Default for Schedule {
    fn default() -> Self {
        Self {
            batch_files: 128,
            batch_bytes: 104857600,
        }
    }
}
impl Schedule {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            (1..=128).contains(&self.batch_files)
                && self.batch_bytes > 0
                && self.batch_bytes <= i64::MAX as u64,
            "batch-files must be in 1..=128 and batch-bytes in 1..=i64::MAX"
        );
        Ok(())
    }
}

/// Resolve before planning, keeping legacy Rclone copy/copyto naming unchanged.
pub(crate) async fn paths(
    config: &Config,
    input: &str,
    output: &str,
) -> Result<(String, String, Mode)> {
    let input = config.expand_alias(input)?;
    let output = config.expand_alias(output)?;
    ensure!(
        !source::is_remote(&input) && !source::is_remote(&output),
        "filecopy requires filesystem paths shared by all participating workers; use copy/copyto for storage remotes"
    );
    let source_leaf = input.trim_end_matches('/');
    let source_leaf = if source_leaf.is_empty() {
        "/"
    } else {
        source_leaf
    };
    let meta = std::fs::symlink_metadata(source_leaf).context("open filecopy source")?;
    ensure!(
        !meta.file_type().is_symlink(),
        "symlink source is unsupported"
    );
    let target_leaf = output.trim_end_matches('/');
    let target_leaf = if target_leaf.is_empty() {
        "/"
    } else {
        target_leaf
    };
    let destination = match std::fs::symlink_metadata(target_leaf) {
        Ok(m) => {
            ensure!(
                !m.file_type().is_symlink(),
                "symlink destination is unsupported"
            );
            Some(m)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    if meta.is_file() {
        let directory = output.ends_with('/') || destination.as_ref().is_some_and(|m| m.is_dir());
        return Ok((
            input,
            output,
            if directory { Mode::Copy } else { Mode::CopyTo },
        ));
    }
    ensure!(
        meta.is_dir(),
        "filecopy source must be a regular file or directory"
    );
    ensure!(
        destination.as_ref().is_none_or(|m| m.is_dir()),
        "directory source requires a directory destination"
    );
    let output = if !input.ends_with('/') {
        match Path::new(&input).file_name() {
            Some(name) => Path::new(&output)
                .join(name)
                .to_str()
                .context("non-UTF8 destination")?
                .to_owned(),
            None => output,
        }
    } else {
        output
    };
    Ok((input, output, Mode::Copy))
}

pub async fn submit(
    queue: Arc<Queue>,
    config: Config,
    input: &str,
    output: &str,
    mode: Mode,
) -> Result<crate::manifest::Submitted> {
    ensure!(
        matches!(mode, Mode::Copy | Mode::CopyTo)
            && config.inventory.is_none()
            && config.transfer.check.is_none(),
        "filecopy jobs support copy only and cannot use bucket inventories or check policies"
    );
    config
        .transfer
        .file_jobs
        .as_ref()
        .context("filecopy schedule missing")?
        .validate()?;
    let (input, output, mode) = paths(&config, input, output).await?;
    crate::manifest::submit(queue, config, &input, &output, mode).await
}

/// Verify the temporary output before atomically publishing a regular file.
pub(crate) async fn copy(config: &Config, task: &Task) -> Result<crate::comparison::Outcome> {
    ensure!(
        task.action == Action::Copy
            && task.source.remote.is_none()
            && task.destination.remote.is_none(),
        "invalid filesystem copy task"
    );
    let source_path = Path::new(&task.source.root).join(&task.object.key);
    let target = Path::new(&task.destination.root).join(task.target_key());
    let before = source::stat(config, &task.source, &task.object.key, false)
        .await?
        .context("filecopy source disappeared")?;
    crate::comparison::unchanged(&task.object, &before)?;
    let mut input = tokio::fs::File::open(&source_path).await?;
    let metadata = input.metadata().await?;
    let parent = target.parent().context("target has no parent")?;
    tokio::fs::create_dir_all(parent).await?;
    storage::validate_local_key(&task.destination, task.target_key())?;
    let temporary = tempfile::Builder::new()
        .prefix(".rustclone-file-")
        .tempfile_in(parent)?;
    let mut output = tokio::fs::File::from_std(temporary.reopen()?);
    let mut buffer = vec![0u8; 1024 * 1024];
    let mut digest = Sha256::new();
    let mut size = 0u64;
    loop {
        let read = input.read(&mut buffer).await?;
        if read == 0 {
            break;
        }
        size = size
            .checked_add(read as u64)
            .context("filecopy size overflow")?;
        ensure!(
            size <= task.object.size,
            "filecopy source grew during transfer"
        );
        digest.update(&buffer[..read]);
        output.write_all(&buffer[..read]).await?;
    }
    ensure!(size == task.object.size, "filecopy source length changed");
    output.flush().await?;
    output.seek(std::io::SeekFrom::Start(0)).await?;
    let expected = digest.finalize();
    let mut actual = Sha256::new();
    loop {
        let read = output.read(&mut buffer).await?;
        if read == 0 {
            break;
        }
        actual.update(&buffer[..read]);
    }
    ensure!(
        expected[..] == actual.finalize()[..],
        "temporary file checksum mismatch"
    );
    let after = source::stat(config, &task.source, &task.object.key, false)
        .await?
        .context("filecopy source disappeared")?;
    crate::comparison::unchanged(&task.object, &after)?;
    output.set_permissions(metadata.permissions()).await?;
    temporary
        .as_file()
        .set_times(std::fs::FileTimes::new().set_modified(metadata.modified()?))?;
    output.sync_all().await?;
    drop(output);
    storage::validate_local_key(&task.destination, task.target_key())?;
    temporary.persist(&target).map_err(|e| e.error)?;
    let directory = tokio::fs::File::open(parent).await?;
    directory.sync_all().await?;
    Ok(crate::comparison::Outcome::verified(CopyReceipt {
        size,
        sha256: hex::encode(expected),
    }))
}

#[derive(clap::Args)]
pub struct Local {
    pub source: Option<String>,
    pub destination: Option<String>,
    #[arg(long, short = 'n', alias = "transfers", default_value_t = 4)]
    pub jobs: usize,
    #[arg(long, default_value_t = 1)]
    pub processes: usize,
    #[command(flatten)]
    pub schedule: Schedule,
    /// Persist the queue for restart/resume; omit for an ephemeral run.
    #[arg(long)]
    pub db: Option<PathBuf>,
    #[arg(long)]
    pub resume: Option<String>,
    #[arg(long)]
    pub dry_run: bool,
}
/// A local run uses exactly the coordinator/worker execution used across nodes.
pub async fn local(config: Config, options: Local) -> Result<()> {
    let Local {
        source,
        destination,
        schedule,
        jobs,
        processes,
        db: database,
        resume,
        dry_run,
    } = options;
    let input = source.as_deref();
    let output = destination.as_deref();
    let resume = resume.as_deref();
    ensure!((1..=256).contains(&jobs), "jobs must be in 1..=256");
    schedule.validate()?;
    ensure!(
        resume.is_none() || database.is_some(),
        "resume requires --db"
    );
    ensure!(
        resume.is_none() || input.is_none() && output.is_none() && !dry_run,
        "resume cannot include source, destination or dry-run"
    );
    ensure!(
        resume.is_none() || schedule == Schedule::default(),
        "resume uses saved partition limits; do not pass new batch limits"
    );
    if dry_run {
        let (input, output, mode) = paths(
            &config,
            input.context("source required")?,
            output.context("destination required")?,
        )
        .await?;
        let mut config = config;
        config.transfer.file_jobs = Some(schedule);
        println!(
            "{}",
            serde_json::to_string_pretty(
                &crate::pipeline::preview(&config, &input, &output, mode).await?
            )?
        );
        return Ok(());
    }
    let temporary = tempfile::tempdir()?;
    let db = database.unwrap_or_else(|| {
        if std::env::var_os("RUSTCLONE_DAEMON_CHILD").is_some() {
            PathBuf::from("rustclone-filecopy.db")
        } else {
            temporary.path().join("filecopy.db")
        }
    });
    if resume.is_none() {
        let (src, dst, _) = paths(
            &config,
            input.context("source required")?,
            output.context("destination required")?,
        )
        .await?;
        let db_path = storage::canonical_future(&std::path::absolute(&db)?)?;
        let source_path = std::fs::canonicalize(&src)?;
        let target_path = storage::canonical_future(&std::path::absolute(&dst)?)?;
        ensure!(
            !db_path.starts_with(&source_path) && !db_path.starts_with(&target_path),
            "queue database must be outside source and destination"
        );
    }
    let queue = Arc::new(Queue::open(&db, 30000, 3)?);
    let _ownership = queue.coordinator_lock()?;
    queue.recover_planning()?;
    let mut config = config;
    let resume = if let Some(job) = resume {
        let state = queue.status(job)?;
        let header = queue.header(job)?;
        ensure!(
            header.transfer.file_jobs.is_some() && header.config_digest == config.fingerprint()?,
            "resume requires a matching filesystem job"
        );
        ensure!(
            state.state != "cancelled",
            "cancelled jobs cannot be resumed"
        );
        if state.state == "failed" {
            queue.retry(job)?;
        }
        Some(job.to_owned())
    } else {
        None
    };
    let request = if resume.is_none() {
        config.transfer.file_jobs = Some(schedule);
        let (src, dst, mode) = paths(
            &config,
            input.context("source required")?,
            output.context("destination required")?,
        )
        .await?;
        // Use contents form after resolving filesystem destination naming.
        let src = if mode == Mode::Copy && std::fs::metadata(&src)?.is_dir() {
            format!("{}/", src.trim_end_matches('/'))
        } else {
            src
        };
        Some((src, dst, mode))
    } else {
        None
    };
    let status =
        crate::pipeline::run_local(queue.clone(), config, request, resume, jobs, processes).await?;
    println!("{}", serde_json::to_string_pretty(&status)?);
    ensure!(
        status.state == "succeeded",
        "filecopy job {} failed; inspect its scan/task errors before resuming",
        status.id
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn file_and_directory_names_and_failed_copy_leave_existing_file_intact() -> Result<()> {
        let root = tempfile::tempdir()?;
        let src = root.path().join("source");
        std::fs::create_dir(&src)?;
        std::fs::write(src.join("item"), b"good")?;
        let dst = root.path().join("destination");
        std::fs::create_dir(&dst)?;
        let config = Config::default();
        let string = |p: &Path| p.to_str().unwrap().to_string();
        assert_eq!(
            paths(
                &config,
                &string(&src.join("item")),
                &string(&dst.join("renamed"))
            )
            .await?
            .2,
            Mode::CopyTo
        );
        assert_eq!(
            paths(&config, &string(&src.join("item")), &string(&dst))
                .await?
                .2,
            Mode::Copy
        );
        assert_eq!(
            paths(&config, &string(&src), &string(&dst)).await?.1,
            string(&dst.join("source"))
        );
        assert_eq!(
            paths(&config, &format!("{}/", src.display()), &string(&dst))
                .await?
                .1,
            string(&dst)
        );
        let mut config = config;
        config.transfer.file_jobs = Some(Schedule::default());
        let target = dst.join("renamed");
        std::fs::write(&target, b"old target")?;
        let plan = crate::engine::plan(
            &config,
            &string(&src.join("item")),
            &string(&target),
            Mode::CopyTo,
        )
        .await?;
        std::fs::write(src.join("item"), b"changed source")?;
        assert!(crate::engine::run(&config, &plan, 2).await.is_err());
        assert_eq!(std::fs::read(&target)?, b"old target");
        assert!(!std::fs::read_dir(&dst)?.any(|p| {
            p.unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".rustclone-file-")
        }));
        Ok(())
    }
    #[tokio::test]
    async fn partition_limits_lease_isolation_and_legacy_worker_exclusion() -> Result<()> {
        let root = tempfile::tempdir()?;
        let src = root.path().join("source");
        std::fs::create_dir(&src)?;
        std::fs::write(src.join("one"), b"data")?;
        let mut config = Config::default();
        config.transfer.file_jobs = Some(Schedule {
            batch_files: 3,
            batch_bytes: 8,
        });
        config.transfer.native_default = true;
        let mut plan = crate::engine::plan(
            &config,
            src.to_str().unwrap(),
            root.path().join("target").to_str().unwrap(),
            Mode::Copy,
        )
        .await?;
        let item = plan.tasks[0].clone();
        plan.tasks = (0..1024)
            .map(|i| {
                let mut task = item.clone();
                task.object.key = format!("{i:05}");
                task
            })
            .collect();
        plan.bytes = 4096;
        let q = Queue::open(&root.path().join("queue.db"), 1000, 3)?;
        let id = q.submit(&config, &plan)?;
        let mut features = crate::queue::WorkerFeatures {
            transfer: true,
            default_comparison: true,
            ..Default::default()
        };
        assert!(q.claim_capabilities(1000, features)?.is_none());
        features.file_jobs = true;
        let first = q.claim_partition(1000, features, true)?;
        assert_eq!(first.len(), 2);
        let second = q.claim_partition(1000, features, true)?;
        assert_eq!(second.len(), 2);
        assert!(
            first
                .iter()
                .all(|a| second.iter().all(|b| a.task_id != b.task_id))
        );
        assert_eq!(q.status(&id)?.running, 4);
        assert!(q.heartbeat(first[1].task_id, &first[1].token, 1800)?);
        q.claim_capabilities(2100, features)?;
        assert!(!q.finish(first[0].task_id, &first[0].token, None, 2100)?);
        assert!(
            q.finish(first[1].task_id, &first[1].token, None, 2100)
                .is_err()
        );
        assert!(q.finish_verified(
            first[1].task_id,
            &first[1].token,
            None,
            Some(&CopyReceipt {
                size: 4,
                sha256: hex::encode(Sha256::digest(b"data"))
            }),
            2100
        )?);
        let large = Queue::open(&root.path().join("oversized.db"), 1000, 3)?;
        plan.tasks[0].object.size = 9;
        large.submit(&config, &plan)?;
        assert_eq!(large.claim_partition(1000, features, true)?.len(), 1);
        Ok(())
    }
}
