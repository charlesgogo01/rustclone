//! Resolve user paths once, keeping object keys separate from store roots.
use crate::{
    bridge,
    model::{Endpoint, Snapshot},
    storage::{self, Config},
};
use anyhow::{Context, Result, ensure};
use object_store::{ObjectStoreExt, path::Path};

#[derive(Debug, Clone)]
pub struct Selection {
    pub endpoint: Endpoint,
    pub file: Option<String>,
}

impl Selection {
    /// Reservations refer to an exact file when selected, otherwise its directory tree.
    pub fn scope(&self) -> Endpoint {
        self.endpoint.scoped(self.file.as_deref())
    }
}

pub(crate) fn is_remote(input: &str) -> bool {
    input
        .split_once(':')
        .is_some_and(|(name, _)| !name.contains('/'))
}

/// Split an explicit file target without creating any directories, even for dry runs.
pub fn file_target(config: &Config, input: &str) -> Result<Selection> {
    let expanded = config.expand_alias(input)?;
    let input = expanded.as_str();
    ensure!(!input.ends_with('/'), "file target must have a file name");
    if is_remote(input) {
        let ep = config.endpoint(input, true)?;
        ensure!(!ep.root.is_empty(), "file target must have a key");
        let (root, key) = ep.root.rsplit_once('/').unwrap_or(("", ep.root.as_str()));
        storage::validate_key(key, false)?;
        return Ok(Selection {
            endpoint: Endpoint {
                remote: ep.remote.clone(),
                root: root.into(),
            },
            file: Some(key.into()),
        });
    }
    let path = std::path::absolute(input)?;
    let key = path
        .file_name()
        .and_then(|s| s.to_str())
        .context("file target must have a UTF-8 name")?;
    storage::validate_key(key, false)?;
    let parent = storage::canonical_future(path.parent().context("file must have a parent")?)?;
    ensure!(
        !parent.exists() || parent.is_dir(),
        "target parent is not a directory"
    );
    let ep = Endpoint {
        remote: None,
        root: parent.to_str().context("non-UTF8 root")?.into(),
    };
    storage::validate_local_key(&ep, key)?;
    let target = parent.join(key);
    ensure!(
        !target.exists() || target.is_file(),
        "file target is a directory"
    );
    Ok(Selection {
        endpoint: ep,
        file: Some(key.into()),
    })
}

pub async fn resolve(config: &Config, input: &str) -> Result<Selection> {
    let expanded = config.expand_alias(input)?;
    let input = expanded.as_str();
    if !is_remote(input) {
        let meta = std::fs::symlink_metadata(input).with_context(|| format!("open {input}"))?;
        ensure!(
            !meta.file_type().is_symlink(),
            "symlink source is unsupported"
        );
        if meta.is_file() {
            ensure!(
                !config.filter.requires_directory(),
                "can't limit to single files when using filters; select the parent directory instead"
            );
            return file_target(config, input);
        }
        ensure!(meta.is_dir(), "source must be a regular file or directory");
        return Ok(Selection {
            endpoint: config.endpoint(input, false)?,
            file: None,
        });
    }
    let endpoint = config.endpoint(input, false)?;
    if !input.ends_with('/') && !endpoint.root.is_empty() {
        let file = file_target(config, input)?;
        if stat(
            config,
            &file.endpoint,
            file.file.as_ref().unwrap(),
            config.is_bridge(&endpoint),
        )
        .await?
        .is_some()
        {
            ensure!(
                !config.filter.requires_directory(),
                "can't limit to single files when using filters; select the parent directory instead"
            );
            return Ok(file);
        }
    }
    Ok(Selection {
        endpoint,
        file: None,
    })
}

pub async fn stat(
    config: &Config,
    ep: &Endpoint,
    key: &str,
    via_bridge: bool,
) -> Result<Option<Snapshot>> {
    storage::validate_key(key, false)?;
    storage::validate_local_key(ep, key)?;
    if ep.remote.is_none() && !std::path::Path::new(&ep.root).exists() {
        return Ok(None);
    }
    if via_bridge {
        return bridge::stat(config, ep, key).await;
    }
    if ep.remote.is_none() {
        // Metadata-only policies must not require permission to read file data.
        // Match object_store's local inode/microsecond/size ETag for later reads.
        let metadata = match std::fs::symlink_metadata(std::path::Path::new(&ep.root).join(key)) {
            Ok(meta) => meta,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        ensure!(
            metadata.is_file() && !metadata.file_type().is_symlink(),
            "local stat requires a regular file"
        );
        let modified = metadata.modified()?;
        #[cfg(unix)]
        let inode = {
            use std::os::unix::fs::MetadataExt;
            metadata.ino()
        };
        #[cfg(not(unix))]
        let inode = 0u64;
        let micros = modified
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros();
        let size = metadata.len();
        return Ok(Some(Snapshot {
            key: key.into(),
            size,
            modified: chrono::DateTime::<chrono::Utc>::from(modified).to_rfc3339(),
            etag: Some(format!("\"{inode:x}-{micros:x}-{size:x}\"")),
            version: None,
        }));
    }
    remote_stat(config.store(ep)?.as_ref(), key).await
}

pub(crate) async fn remote_stat(
    store: &dyn object_store::ObjectStore,
    key: &str,
) -> Result<Option<Snapshot>> {
    match store.head(&Path::parse(key)?).await {
        Ok(meta) => Ok(Some(storage::snapshot(meta))),
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

pub async fn objects(
    config: &Config,
    selection: &Selection,
    via_bridge: bool,
) -> Result<Vec<Snapshot>> {
    let objects = if let Some(key) = &selection.file {
        vec![
            stat(config, &selection.endpoint, key, via_bridge)
                .await?
                .context("source file not found")?,
        ]
    } else if !via_bridge && selection.endpoint.remote.is_none() {
        use futures::TryStreamExt;
        let mut files: Vec<_> = crate::manifest::objects(config, selection, via_bridge, false)
            .await?
            .try_collect()
            .await?;
        files.sort_by(|a, b| a.key.cmp(&b.key));
        files
    } else if via_bridge {
        bridge::list(config, &selection.endpoint).await?
    } else {
        storage::list(&config.store(&selection.endpoint)?).await?
    };
    let mut filtered = Vec::with_capacity(objects.len());
    for item in objects {
        if crate::modtime::selected(config, &selection.endpoint, &item).await? {
            filtered.push(item);
        }
    }
    let objects = filtered;
    Ok(objects)
}
