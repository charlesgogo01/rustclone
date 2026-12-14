//! Streaming submission and shared loopback/multi-node execution lifecycle.
use crate::{cluster, model::*, queue::Queue, storage::Config};
use anyhow::{Context, Result, ensure};
use std::sync::{Arc, Mutex};
#[derive(Default)]
pub(crate) struct Scans(Mutex<Vec<tokio::task::JoinHandle<()>>>);
impl Scans {
    pub fn register(&self, task: tokio::task::JoinHandle<()>) {
        let mut tasks = self.0.lock().unwrap_or_else(|e| e.into_inner());
        tasks.retain(|t| !t.is_finished());
        tasks.push(task);
    }
    pub async fn stop(&self) {
        let tasks = std::mem::take(&mut *self.0.lock().unwrap_or_else(|e| e.into_inner()));
        for task in &tasks {
            task.abort();
        }
        for task in tasks {
            let _ = task.await;
        }
    }
}
pub(crate) async fn start(
    queue: Arc<Queue>,
    mut config: Config,
    source: &str,
    destination: &str,
    mode: Mode,
) -> Result<(crate::manifest::Submitted, tokio::task::JoinHandle<()>)> {
    let (source, destination, mode) = if config.transfer.file_jobs.is_some() {
        crate::filecopy::paths(&config, source, destination).await?
    } else {
        (source.to_owned(), destination.to_owned(), mode)
    };
    if let Some(spec) = &config.list_directory {
        spec.validate()?;
    }
    if let Some(spec) = config.inventory.take() {
        config.list_directory = Some(crate::listdir::Spec::from_manifest(spec)?);
    }
    let source = if config.list_directory.is_some() && crate::source::is_remote(&source) {
        format!("{}/", source.trim_end_matches('/'))
    } else {
        source
    };
    crate::manifest::start(queue, config, &source, &destination, mode).await
}

pub(crate) async fn run_local(
    queue: Arc<Queue>,
    config: Config,
    request: Option<(String, String, Mode)>,
    resume: Option<String>,
    transfers: usize,
    processes: usize,
) -> Result<JobStatus> {
    ensure!(
        (1..=256).contains(&transfers),
        "transfers must be in 1..=256"
    );
    ensure!((1..=64).contains(&processes), "processes must be in 1..=64");
    let scans = Arc::new(Scans::default());
    let (control, watch) = crate::live::Control::start(
        config.runtime_file.clone(),
        config.runtime.clone(),
        Some(queue.clone()),
    )
    .await?;
    let _watch = watch.map(tokio_util::task::AbortOnDropHandle::new);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let token = uuid::Uuid::new_v4().to_string();
    let job = if let Some(job) = resume {
        job
    } else {
        let (source, destination, mode) = request.context("local migration request missing")?;
        if config.streaming || config.inventory.is_none() {
            let (submitted, task) =
                start(queue.clone(), config.clone(), &source, &destination, mode).await?;
            scans.register(task);
            submitted.job_id
        } else {
            crate::manifest::submit(queue.clone(), config.clone(), &source, &destination, mode)
                .await?
                .job_id
        }
    };
    let router = cluster::router_controlled(
        queue.clone(),
        config.clone(),
        token.clone(),
        control,
        scans.clone(),
        Some(job.clone()),
    );
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let mut children = crate::daemon::Children::default();
    let mut worker = None;
    let result: Result<JobStatus> = async {
        if processes == 1 {
            let (ready, started) = tokio::sync::oneshot::channel();
            worker = Some(tokio::spawn(cluster::worker_body(
                config.clone(),
                cluster::Client::new(&url, token.clone())?,
                transfers,
                None,
                format!("worker-{}", std::process::id()),
                Some(ready),
            )));
            if started.await.is_err() {
                worker.take().expect("local worker exists").await??;
                anyhow::bail!("local worker exited before startup");
            }
        } else {
            for index in 0..processes {
                children.spawn_worker(
                    &url, &token, transfers, &format!("local.{index}"),
                    config.runtime_file.as_deref(), config.invocation_file.as_deref(),
                )?;
            }
            children.wait_ready().await?;
        }
        eprintln!("migration job {job}");
        crate::daemon::ready()?;
        let shutdown = crate::live::shutdown_signal();
        tokio::pin!(shutdown);
        loop {
            if !queue.active(&job)? {
                return queue.status(&job);
            }
            ensure!(worker.as_ref().is_none_or(|w| !w.is_finished()), "local worker stopped unexpectedly");
            children.check()?;
            tokio::select! {
                _ = tokio::time::sleep(std::time::Duration::from_millis(100)) => (),
                _ = &mut shutdown => anyhow::bail!("migration interrupted; use the saved database to resume completed-scan jobs"),
            }
        }
    }.await;
    scans.stop().await;
    if let Some(worker) = worker {
        worker.abort();
        let _ = worker.await;
    }
    children.stop();
    server.abort();
    let _ = server.await;
    result
}

#[allow(clippy::too_many_arguments)]
pub async fn local_command(
    queue: Arc<Queue>,
    config: Config,
    source: String,
    destination: String,
    mode: Mode,
    transfers: usize,
    processes: usize,
) -> Result<JobStatus> {
    let _ownership = queue.coordinator_lock()?;
    queue.recover(&config)?;
    run_local(
        queue,
        config,
        Some((source, destination, mode)),
        None,
        transfers,
        processes,
    )
    .await
}

pub fn validate_database(
    config: &Config,
    database: &std::path::Path,
    source: &str,
    destination: &str,
) -> Result<()> {
    let database = crate::storage::canonical_future(&std::path::absolute(database)?)?;
    let mut paths = vec![source.to_owned(), destination.to_owned()];
    if let Some(spec) = &config.list_directory {
        paths.push(spec.directory.clone());
    }
    for input in paths {
        let input = config.expand_alias(&input)?;
        if !crate::source::is_remote(&input) {
            let root = crate::storage::canonical_future(&std::path::absolute(input)?)?;
            ensure!(
                !database.starts_with(&root),
                "queue database must be outside source, destination and input-list directories"
            );
        }
    }
    Ok(())
}

/// Materialize an explicitly requested preview without starting workers or writing targets.
pub async fn preview(config: &Config, source: &str, destination: &str, mode: Mode) -> Result<Plan> {
    if config.list_directory.is_none() {
        return crate::engine::plan(config, source, destination, mode).await;
    }
    let temp = tempfile::tempdir()?;
    let queue = Arc::new(Queue::open(&temp.path().join("preview.db"), 30000, 3)?);
    let source = if crate::source::is_remote(source) {
        format!("{}/", source.trim_end_matches('/'))
    } else {
        source.to_owned()
    };
    let (submitted, scan) =
        crate::manifest::start(queue.clone(), config.clone(), &source, destination, mode).await?;
    scan.await?;
    let status = queue.status(&submitted.job_id)?;
    ensure!(
        status.scan_error.is_none(),
        "list preview failed: {}",
        status.scan_error.unwrap_or_default()
    );
    queue.materialized_plan(&submitted.job_id)
}
