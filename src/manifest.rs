//! Bounded, disk-backed planning with streaming publication and optional atomic scans.
use crate::{
    model::*,
    queue::Queue,
    source::Selection,
    storage::{self, Config},
};
use anyhow::{Context, Result};
use futures::{
    StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use object_store::{ObjectStore, path::Path};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
pub const BATCH: usize = 128;
#[derive(Debug, Serialize, Deserialize)]
pub struct Submitted {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub scanning: bool,
    pub job_id: String,
    pub tasks: usize,
    pub bytes: u64,
}

pub async fn submit(
    queue: Arc<Queue>,
    mut config: Config,
    source: &str,
    destination: &str,
    mode: Mode,
) -> Result<Submitted> {
    config.governor = queue.governor.clone();
    if config.inventory.is_some() {
        return crate::inventory::submit(queue, config, source, destination, mode).await;
    }
    if config
        .transfer
        .check
        .as_ref()
        .is_some_and(|s| s.checkfile.is_some())
    {
        return crate::checksum::submit(queue, config, source, destination, mode).await;
    }
    let (header, selected, target) =
        crate::engine::prepare(&config, source, destination, mode).await?;
    let planning = queue.begin_planning(&config, header).await?;
    scan(planning, config, selected, target, mode).await
}

pub(crate) async fn scan(
    mut planning: crate::queue::Planning,
    config: Config,
    selected: Selection,
    target: Selection,
    mode: Mode,
) -> Result<Submitted> {
    let result: Result<()> = async {
        let via_bridge = config.is_bridge(&selected.endpoint) || config.is_bridge(&target.endpoint);
        for (is_source, selection) in [(true, &selected), (false, &target)] {
            if !is_source && !matches!(mode, Mode::Sync | Mode::Check) {
                continue;
            }
            let mut listing = objects(&config, selection, via_bridge, !is_source).await?;
            let mut batch = Vec::with_capacity(BATCH);
            let mut flush = tokio::time::interval(std::time::Duration::from_millis(100));
            flush.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            flush.tick().await;
            loop {
                let next = tokio::select! {
                    item = listing.try_next() => item?,
                    _ = flush.tick(), if config.streaming && !batch.is_empty() => {
                        planning.append(is_source, std::mem::replace(&mut batch, Vec::with_capacity(BATCH))).await?;
                        continue;
                    }
                };
                let Some(object) = next else { break };
                let include = if !is_source && selected.file.is_some() {
                    true
                } else if !is_source && mode == Mode::Sync && config.filter.spec().delete_excluded {
                    config.filter.within_depth(&object.key)
                } else {
                    crate::modtime::selected(&config, &selection.endpoint, &object).await?
                };
                if include {
                    if is_source {
                        validate_source_name(&config, &selection.endpoint, via_bridge, &object.key)?;
                    }
                    batch.push(object);
                }
                let first = config.streaming && is_source && planning.source_count() == 0 && !batch.is_empty();
                if batch.len() == BATCH || first {
                    planning
                        .append(
                            is_source,
                            std::mem::replace(&mut batch, Vec::with_capacity(BATCH)),
                        )
                        .await?;
                }
            }
            if !batch.is_empty() {
                planning.append(is_source, batch).await?;
            }
        }
        Ok(())
    }
    .await;
    if let Err(error) = result {
        planning
            .abort_error(&format!("{error:#}"))
            .await
            .context("failed to cancel unpublished manifest")?;
        return Err(error);
    }
    planning.finish().await
}

pub(crate) async fn start(
    queue: Arc<Queue>,
    mut config: Config,
    source: &str,
    destination: &str,
    mode: Mode,
) -> Result<(Submitted, tokio::task::JoinHandle<()>)> {
    config.governor = queue.governor.clone();
    config.stream_local_walk = true;
    let (header, selected, target) =
        crate::engine::prepare(&config, source, destination, mode).await?;
    let planning = queue.begin_planning(&config, header).await?;
    let submitted = planning.submitted();
    let task = launch(planning, config, selected, target, mode);
    Ok((submitted, task))
}

pub(crate) fn launch(
    planning: crate::queue::Planning,
    config: Config,
    selected: Selection,
    target: Selection,
    mode: Mode,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let result = if config.list_directory.is_some() {
            crate::listdir::scan(planning, config, selected, target, mode).await
        } else if planning.resumable {
            crate::resume::bucket(planning, config, selected).await
        } else {
            scan(planning, config, selected, target, mode).await
        };
        if let Err(error) = result {
            eprintln!("streaming scan failed: {error:#}");
        }
    })
}

pub(crate) async fn objects(
    config: &Config,
    selection: &Selection,
    via_bridge: bool,
    allow_missing: bool,
) -> Result<BoxStream<'static, Result<Snapshot>>> {
    if let Some(key) = &selection.file {
        let item = crate::source::stat(config, &selection.endpoint, key, via_bridge).await?;
        if !allow_missing {
            anyhow::ensure!(item.is_some(), "source file not found");
        }
        return Ok(stream::iter(item.into_iter().map(Ok)).boxed());
    }
    if allow_missing
        && selection.endpoint.remote.is_none()
        && !std::path::Path::new(&selection.endpoint.root).exists()
    {
        return Ok(stream::empty().boxed());
    }
    if (config.stream_local_walk || (!via_bridge && !allow_missing))
        && selection.endpoint.remote.is_none()
    {
        return Ok(local_files(
            config.clone(),
            selection.endpoint.clone(),
            via_bridge,
            allow_missing,
        ));
    }
    if via_bridge {
        return crate::bridge::stream_list(config, &selection.endpoint, allow_missing);
    }
    let store = config.store(&selection.endpoint)?;
    let directory_protocol = selection
        .endpoint
        .remote
        .as_ref()
        .and_then(|name| config.service(name))
        .is_some_and(|service| {
            matches!(
                service,
                crate::native::ServiceConfig::Webdav { .. }
                    | crate::native::ServiceConfig::Ftp { .. }
                    | crate::native::ServiceConfig::Sftp { .. }
            )
        });
    let listing = if directory_protocol {
        directory_files(store)
    } else {
        store.list(None)
    };
    Ok(stream::try_unfold(
        (listing, false),
        move |(mut listing, mut seen)| async move {
            let next = match listing.try_next().await {
                Err(object_store::Error::NotFound { .. }) if allow_missing && !seen => None,
                result => result?,
            };
            if let Some(meta) = next {
                seen = true;
                let snapshot = storage::snapshot(meta);
                storage::validate_key(&snapshot.key, false)?;
                Ok(Some((snapshot, (listing, seen))))
            } else {
                Ok(None)
            }
        },
    )
    .boxed())
}

// object_store's local backend treats name#digits as temporary writes.
// A source with that spelling must not silently disappear from a sync.
fn reserved_name(key: &str) -> bool {
    key.rsplit('/')
        .next()
        .and_then(|name| name.split_once('#'))
        .is_some_and(|(_, suffix)| !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit()))
}

pub(crate) fn validate_source_name(
    config: &Config,
    endpoint: &Endpoint,
    bridge: bool,
    key: &str,
) -> Result<()> {
    anyhow::ensure!(
        endpoint.remote.is_some()
            || bridge
            || config.transfer.file_jobs.is_some()
            || !reserved_name(key),
        "reserved local source filename {key}: use filecopy for filesystem copies or exclude this name"
    );
    Ok(())
}

// Walk on the blocking pool. A bounded channel allows the first file to be
// leased while later directories are still unopened. Never follow a symlink.
fn local_files(
    config: Config,
    endpoint: Endpoint,
    bridge: bool,
    destination: bool,
) -> BoxStream<'static, Result<Snapshot>> {
    let (tx, rx) = tokio::sync::mpsc::channel(BATCH);
    let root = std::path::PathBuf::from(&endpoint.root);
    let native_store = !bridge && config.transfer.file_jobs.is_none();
    let walker = tokio::task::spawn_blocking(move || -> Result<()> {
        for item in walkdir::WalkDir::new(&root)
            .follow_root_links(false)
            .follow_links(false)
        {
            let entry = item?;
            anyhow::ensure!(
                !entry.file_type().is_symlink(),
                "symlinks require compat mode: {}",
                entry.path().display()
            );
            if !entry.file_type().is_file() {
                continue;
            }
            let key = entry
                .path()
                .strip_prefix(&root)?
                .to_str()
                .context("non-UTF8 local key")?;
            #[cfg(windows)]
            let key = &key.replace('\\', "/");
            storage::validate_key(key, false)?;
            if destination && native_store && reserved_name(key) {
                continue;
            }
            if tx.blocking_send(key.to_owned()).is_err() {
                break;
            }
        }
        Ok(())
    });
    stream::try_unfold(
        (rx, walker, config, endpoint),
        move |(mut rx, walker, config, ep)| async move {
            if let Some(key) = rx.recv().await {
                let item = crate::source::stat(&config, &ep, &key, bridge)
                    .await?
                    .context("file disappeared during scan")?;
                Ok(Some((item, (rx, walker, config, ep))))
            } else {
                walker.await??;
                Ok(None)
            }
        },
    )
    .boxed()
}

/// Directory protocols materialize one directory response, not the whole tree.
/// Strict child checks prevent server-provided parent/cycle paths from escaping.
fn directory_files(
    store: Arc<dyn ObjectStore>,
) -> BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
    struct State {
        store: Arc<dyn ObjectStore>,
        pending: Vec<Option<Path>>,
        files: std::vec::IntoIter<object_store::ObjectMeta>,
    }
    stream::try_unfold(
        State {
            store,
            pending: vec![None],
            files: vec![].into_iter(),
        },
        |mut state| async move {
            loop {
                if let Some(object) = state.files.next() {
                    return Ok(Some((object, state)));
                }
                let Some(prefix) = state.pending.pop() else {
                    return Ok(None);
                };
                let result = state.store.list_with_delimiter(prefix.as_ref()).await?;
                let parent = prefix.as_ref().map(Path::as_ref).unwrap_or("");
                for path in result.common_prefixes {
                    let child = path.as_ref().trim_end_matches('/');
                    if child.is_empty()
                        || child.rsplit_once('/').map(|(p, _)| p).unwrap_or("") != parent
                    {
                        return Err(crate::native::error(std::io::Error::other(
                            "directory listing returned a non-child path",
                        )));
                    }
                    state.pending.push(Some(path));
                }
                state.files = result.objects.into_iter();
            }
        },
    )
    .boxed()
}

#[cfg(test)]
mod tests {
    use super::*;
    fn header(mode: Mode) -> Result<Plan> {
        Ok(Plan {
            inventory: None,
            transfer: Default::default(),
            filters: None,
            config_digest: Config::default().fingerprint()?,
            mode,
            source: Endpoint {
                remote: None,
                root: "/source".into(),
            },
            destination: Endpoint {
                remote: None,
                root: "/destination".into(),
            },
            source_key: None,
            destination_key: None,
            tasks: vec![],
            bytes: 0,
        })
    }
    fn item(key: &str) -> Snapshot {
        Snapshot {
            key: key.into(),
            size: 7,
            modified: "2026-01-01T00:00:00Z".into(),
            etag: None,
            version: None,
        }
    }
    #[tokio::test]
    async fn unpublished_batches_cannot_be_claimed_and_abort_releases_reservation() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let queue = Arc::new(Queue::open(&temp.path().join("queue.db"), 1000, 2)?);
        let config = Config::default();
        let plan = header(Mode::Sync)?;
        let mut staging = queue.begin_planning(&config, plan.clone()).await?;
        let id = staging.id_for_test().to_string();
        staging.append(true, vec![item("a"), item("b")]).await?;
        assert_eq!(queue.status(&id)?.state, "planning");
        assert!(queue.claim_with(100, true, true)?.is_none());
        assert!(queue.begin_planning(&config, plan.clone()).await.is_err());
        assert!(
            staging
                .append(true, vec![item("duplicate"), item("duplicate")])
                .await
                .is_err()
        );
        assert_eq!(
            queue.status(&id)?.pending,
            2,
            "bad batch is rolled back atomically"
        );
        staging.abort().await?;
        assert_eq!(queue.status(&id)?.cancelled, 2);
        assert_eq!(queue.status(&id)?.state, "cancelled");
        let mut next = queue.begin_planning(&config, plan).await?;
        next.abort().await?;
        Ok(())
    }
    #[tokio::test]
    async fn activation_preserves_sync_barriers_and_receipt_move_counts() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let queue = Arc::new(Queue::open(&temp.path().join("queue.db"), 1000, 2)?);
        let config = Config::default();
        let mut staging = queue.begin_planning(&config, header(Mode::Sync)?).await?;
        staging.append(true, vec![item("a"), item("b")]).await?;
        staging
            .append(false, vec![item("a"), item("extra")])
            .await?;
        assert!(queue.claim(100)?.is_none());
        let published = staging.finish().await?;
        assert_eq!((published.tasks, published.bytes), (3, 14));
        let one = queue.claim(100)?.unwrap();
        let two = queue.claim(100)?.unwrap();
        assert_eq!(one.task.action, Action::Copy);
        assert_eq!(two.task.action, Action::Copy);
        assert!(queue.claim(100)?.is_none());
        queue.finish(one.task_id, &one.token, None, 101)?;
        queue.finish(two.task_id, &two.token, None, 101)?;
        let deletion = queue.claim(102)?.unwrap();
        assert_eq!(deletion.task.action, Action::Delete);
        queue.finish(deletion.task_id, &deletion.token, None, 103)?;
        assert_eq!(queue.status(&published.job_id)?.state, "succeeded");
        let mut moving = queue.begin_planning(&config, header(Mode::Move)?).await?;
        moving.append(true, vec![item("file")]).await?;
        let published = moving.finish().await?;
        assert_eq!(published.tasks, 2);
        assert!(queue.claim_for(110, false)?.is_none());
        assert_eq!(
            queue.claim_for(110, true)?.unwrap().task.action,
            Action::MoveCopy
        );
        Ok(())
    }
    #[tokio::test]
    async fn startup_cancels_abandoned_scans_without_touching_published_work() -> Result<()> {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("queue.db");
        let queue = Arc::new(Queue::open(&path, 1000, 2)?);
        let config = Config::default();
        let mut staging = queue.begin_planning(&config, header(Mode::Copy)?).await?;
        let id = staging.id_for_test().to_string();
        staging.append(true, vec![item("a")]).await?;
        // Simulate abrupt loss without running the guard's abort cleanup.
        staging.disarm_for_test();
        drop(staging);
        drop(queue);
        let queue = Arc::new(Queue::open(&path, 1000, 2)?);
        assert_eq!(queue.recover_planning()?, 1);
        assert!(queue.claim(100)?.is_none());
        assert_eq!(queue.status(&id)?.state, "cancelled");
        let mut next = queue.begin_planning(&config, header(Mode::Check)?).await?;
        next.append(true, vec![item("a")]).await?;
        assert!(next.append(false, vec![item("extra")]).await.is_err());
        next.abort().await?;
        let mut next = queue.begin_planning(&config, header(Mode::Copy)?).await?;
        next.append(true, vec![item("a")]).await?;
        let published = next.finish().await?;
        assert_eq!(queue.recover_planning()?, 0);
        assert_eq!(queue.status(&published.job_id)?.state, "running");
        Ok(())
    }
}
