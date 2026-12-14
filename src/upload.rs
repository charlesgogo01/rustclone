//! Durable multipart uploads: replay and hash source bytes, reuse acknowledged parts.
use crate::{engine, model::*, storage::Config};
use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::TryStreamExt;
use object_store::{
    GetOptions, ObjectStore, ObjectStoreExt,
    multipart::{MultipartStore, PartId},
    path::Path,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, sync::Arc};

pub const MIN_PART: u64 = 8 * 1024 * 1024;
pub fn part_size(size: u64) -> Result<u64> {
    let value = size
        .div_ceil(10_000)
        .div_ceil(1024 * 1024)
        .max(8)
        .checked_mul(1024 * 1024)
        .context("part size overflow")?;
    ensure!(
        value <= 5 * 1024 * 1024 * 1024,
        "multipart part exceeds service limit"
    );
    Ok(value)
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Part {
    pub size: u64,
    pub sha256: String,
    pub etag: String,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    pub upload_id: String,
    pub part_size: u64,
    pub parts: BTreeMap<u32, Part>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub enum Command {
    Load,
    Begin {
        upload_id: String,
        part_size: u64,
    },
    Part {
        upload_id: String,
        index: u32,
        part: Part,
    },
    Reset {
        upload_id: String,
    },
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    pub task_id: i64,
    pub token: String,
    pub command: Command,
}
fn bounded(value: &str, limit: usize) -> bool {
    !value.is_empty() && value.len() <= limit && !value.chars().any(char::is_control)
}
pub(crate) fn validate_id(id: &str) -> Result<()> {
    ensure!(bounded(id, 8192), "invalid multipart upload identifier");
    Ok(())
}
pub(crate) fn validate_part(size: u64, chunk: u64, index: u32, part: &Part) -> Result<()> {
    let start = u64::from(index)
        .checked_mul(chunk)
        .context("part offset overflow")?;
    ensure!(
        chunk == part_size(size)?
            && start < size
            && index < 10_000
            && part.size == (size - start).min(chunk),
        "invalid multipart part geometry"
    );
    CopyReceipt {
        size: part.size,
        sha256: part.sha256.clone(),
    }
    .validate(part.size)?;
    ensure!(bounded(&part.etag, 1024), "invalid multipart part ETag");
    Ok(())
}
#[async_trait]
pub trait Journal: Send + Sync {
    async fn load(&self) -> Result<Option<Checkpoint>>;
    async fn begin(&self, id: &str, part_size: u64) -> Result<Checkpoint>;
    async fn part(&self, id: &str, index: u32, part: &Part) -> Result<()>;
    async fn reset(&self, id: &str) -> Result<()>;
}
pub(crate) fn backend(
    config: &Config,
    task: &Task,
) -> Result<Option<(Arc<dyn MultipartStore>, Path)>> {
    if task.object.size < 2 * MIN_PART
        || config.is_bridge(&task.source)
        || config.is_bridge(&task.destination)
    {
        return Ok(None);
    }
    let Some(name) = &task.destination.remote else {
        return Ok(None);
    };
    if crate::crypt::definition(config, name)?.is_some() {
        return Ok(None);
    }
    let path = if task.destination.root.is_empty() {
        task.target_key().to_string()
    } else {
        format!("{}/{}", task.destination.root, task.target_key())
    };
    let path = Path::parse(path)?;
    if let Some(service) = config.service(name) {
        if matches!(service, crate::native::ServiceConfig::TosNative { .. }) {
            return Ok(Some((
                Arc::new(crate::tos_upload::TosMultipart::new(config, &service)?),
                path,
            )));
        }
        return Ok(None);
    }
    if config.is_bridge(&task.destination) {
        return Ok(None);
    }
    Ok(Some((Arc::new(config.s3(&config.remote(name)?)?), path)))
}

/// Source bytes are re-read even for acknowledged parts. The journal saves upload
/// bandwidth, not source validation; a SHA-256 mismatch never reaches completion.
pub(crate) async fn copy(
    task: &Task,
    src: Arc<dyn ObjectStore>,
    dst: Arc<dyn ObjectStore>,
    backend: Arc<dyn MultipartStore>,
    path: Path,
    journal: &dyn Journal,
    attributes: object_store::Attributes,
) -> Result<CopyReceipt> {
    let key = Path::parse(&task.object.key)?;
    let target = Path::parse(task.target_key())?;
    engine::unchanged(&task.object, &src.head(&key).await?)?;
    // Also handles a completed upload whose response or finish report was lost.
    let target_meta = match dst.head(&target).await {
        Ok(meta) => Some(meta),
        Err(object_store::Error::NotFound { .. }) => None,
        Err(error) => return Err(error.into()),
    };
    if let Some(meta) = target_meta
        && meta.size == task.object.size
        && (!task.transfer.force_data() || journal.load().await?.is_some())
    {
        let (a, b) = tokio::try_join!(engine::digest(&src, &key), engine::digest(&dst, &target))?;
        engine::unchanged(&task.object, &src.head(&key).await?)?;
        if a == b {
            if let Some(cp) = journal.load().await? {
                match backend.abort_multipart(&path, &cp.upload_id).await {
                    Ok(()) | Err(object_store::Error::NotFound { .. }) => (),
                    Err(e) => return Err(e.into()),
                }
                journal.reset(&cp.upload_id).await?;
            }
            return Ok(CopyReceipt {
                size: a.0,
                sha256: a.1,
            });
        }
    }
    let chunk = part_size(task.object.size)?;
    let checkpoint = if let Some(cp) = journal.load().await? {
        cp
    } else {
        let id = backend
            .create_multipart_opts(
                &path,
                object_store::PutMultipartOptions {
                    attributes,
                    ..Default::default()
                },
            )
            .await?;
        // Never upload bytes until ownership and the upload ID are durable.
        match journal.begin(&id, chunk).await {
            Ok(cp) => {
                if cp.upload_id != id {
                    let _ = backend.abort_multipart(&path, &id).await;
                }
                cp
            }
            Err(e) => {
                let _ = backend.abort_multipart(&path, &id).await;
                return Err(e);
            }
        }
    };
    ensure!(
        checkpoint.part_size == chunk,
        "checkpoint part geometry differs from source"
    );
    for (&index, part) in &checkpoint.parts {
        validate_part(task.object.size, chunk, index, part)?;
    }
    let result = src
        .get_opts(
            &key,
            GetOptions {
                if_match: task.object.etag.clone(),
                version: task.object.version.clone(),
                ..Default::default()
            },
        )
        .await?;
    engine::unchanged(&task.object, &result.meta)?;
    let mut stream = result.into_stream();
    let mut buffer = BytesMut::new();
    let mut hash = Sha256::new();
    let mut size = 0u64;
    let mut parts = Vec::new();
    let capacity = usize::try_from(chunk)?;
    while let Some(mut bytes) = stream.try_next().await? {
        size = size
            .checked_add(bytes.len() as u64)
            .context("source length overflow")?;
        ensure!(size <= task.object.size, "source length changed");
        hash.update(&bytes);
        while !bytes.is_empty() {
            let count = (capacity - buffer.len()).min(bytes.len());
            buffer.extend_from_slice(&bytes.split_to(count));
            if buffer.len() == capacity {
                parts.push(
                    put(
                        &checkpoint,
                        parts.len(),
                        buffer.split().freeze(),
                        &*backend,
                        &path,
                        journal,
                    )
                    .await?,
                );
            }
        }
    }
    if !buffer.is_empty() {
        parts.push(
            put(
                &checkpoint,
                parts.len(),
                buffer.freeze(),
                &*backend,
                &path,
                journal,
            )
            .await?,
        );
    }
    ensure!(size == task.object.size, "source length changed");
    engine::unchanged(&task.object, &src.head(&key).await?)?;
    // This authenticated journal read is a final lease check, not storage fencing.
    let current = journal
        .load()
        .await?
        .context("multipart checkpoint disappeared")?;
    ensure!(
        current.upload_id == checkpoint.upload_id,
        "multipart upload changed"
    );
    crate::cluster::before_publish().await?;
    match backend
        .complete_multipart(&path, &checkpoint.upload_id, parts)
        .await
    {
        Ok(_) => (),
        Err(error) => {
            if matches!(error, object_store::Error::NotFound { .. }) {
                journal.reset(&checkpoint.upload_id).await?;
            }
            return Err(error.into());
        }
    }
    let expected = (size, hex::encode(hash.finalize()));
    ensure!(
        engine::digest(&dst, &target).await? == expected,
        "resumed upload checksum mismatch"
    );
    // Reset only after validating published bytes. A crash before reset/finish is
    // recovered by the same full-content check at the beginning of the retry.
    journal.reset(&checkpoint.upload_id).await?;
    Ok(CopyReceipt {
        size: expected.0,
        sha256: expected.1,
    })
}
async fn put(
    cp: &Checkpoint,
    index: usize,
    data: Bytes,
    backend: &dyn MultipartStore,
    path: &Path,
    journal: &dyn Journal,
) -> Result<PartId> {
    let index = u32::try_from(index)?;
    let sha256 = hex::encode(Sha256::digest(&data));
    if let Some(part) = cp.parts.get(&index) {
        ensure!(
            part.size == data.len() as u64 && part.sha256 == sha256,
            "source bytes differ from acknowledged multipart part"
        );
        return Ok(PartId {
            content_id: part.etag.clone(),
        });
    }
    let size = data.len() as u64;
    let result = match backend
        .put_part(path, &cp.upload_id, index as usize, data.into())
        .await
    {
        Ok(part) => part,
        Err(error) => {
            if matches!(error, object_store::Error::NotFound { .. }) {
                journal.reset(&cp.upload_id).await?;
            }
            return Err(error.into());
        }
    };
    journal
        .part(
            &cp.upload_id,
            index,
            &Part {
                size,
                sha256,
                etag: result.content_id.clone(),
            },
        )
        .await?;
    Ok(result)
}

pub(crate) async fn discard(config: &Config, task: &Task, journal: &dyn Journal) -> Result<()> {
    if task.action != crate::model::Action::Copy || task.object.size < 2 * MIN_PART {
        return Ok(());
    }
    let Some((backend, path)) = backend(config, task)? else {
        return Ok(());
    };
    if let Some(checkpoint) = journal.load().await? {
        match backend.abort_multipart(&path, &checkpoint.upload_id).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => (),
            Err(error) => return Err(error.into()),
        }
        journal.reset(&checkpoint.upload_id).await?;
    }
    Ok(())
}
