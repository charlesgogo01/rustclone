//! Native inspection commands share path resolution and snapshot-checked streaming reads.
use crate::{
    engine,
    model::{Endpoint, Snapshot},
    source::{self, Selection},
    storage::{self, Config},
};
use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Local};
use futures::TryStreamExt;
use object_store::{GetOptions, GetRange, ObjectStoreExt, path::Path};
use serde::Serialize;
use std::collections::BTreeMap;
use tokio::io::{AsyncWrite, AsyncWriteExt};

pub use crate::hashing::Algorithm as Hash;

#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct Item {
    pub path: String,
    pub name: String,
    pub size: i64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub mime_type: String,
    pub mod_time: String,
    pub is_dir: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hashes: Option<BTreeMap<String, String>>,
}

#[derive(Debug, Clone, Default)]
pub struct Options {
    pub recursive: bool,
    pub files_only: bool,
    pub dirs_only: bool,
    pub no_modtime: bool,
    pub no_mimetype: bool,
    pub hashes: Vec<Hash>,
    pub all_hashes: bool,
}

fn file_item(snapshot: &Snapshot, options: &Options, local: bool) -> Result<Item> {
    Ok(Item {
        path: snapshot.key.clone(),
        name: snapshot.key.rsplit('/').next().unwrap().into(),
        size: i64::try_from(snapshot.size).context("file too large for lsjson size")?,
        mime_type: if options.no_mimetype {
            String::new()
        } else {
            mime_guess::from_path(&snapshot.key)
                .first_or_octet_stream()
                .to_string()
        },
        mod_time: if options.no_modtime {
            String::new()
        } else if local {
            DateTime::parse_from_rfc3339(&snapshot.modified)?
                .with_timezone(&Local)
                .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
        } else {
            snapshot.modified.clone()
        },
        is_dir: false,
        hashes: None,
    })
}

fn directory_item(path: String, modified: String, options: &Options) -> Item {
    Item {
        name: path.rsplit('/').next().unwrap_or("").into(),
        path,
        size: -1,
        mime_type: if options.no_mimetype {
            String::new()
        } else {
            "inode/directory".into()
        },
        mod_time: if options.no_modtime {
            String::new()
        } else {
            modified
        },
        is_dir: true,
        hashes: None,
    }
}

async fn native_selection(config: &Config, input: &str) -> Result<Selection> {
    let selection = source::resolve(config, input).await?;
    ensure!(
        !config.is_bridge(&selection.endpoint),
        "native inspection commands require a native endpoint; use compat for bridged backends"
    );
    Ok(selection)
}

pub async fn items(config: &Config, input: &str, options: &Options) -> Result<Vec<Item>> {
    ensure!(
        !(options.files_only && options.dirs_only),
        "files-only and dirs-only are mutually exclusive"
    );
    let selection = native_selection(config, input).await?;
    let snapshots = source::objects(config, &selection, false).await?;
    let mut entries = BTreeMap::new();
    for snapshot in &snapshots {
        if !options.dirs_only
            && (selection.file.is_some() || options.recursive || !snapshot.key.contains('/'))
        {
            let mut item = file_item(snapshot, options, selection.endpoint.remote.is_none())?;
            if !options.hashes.is_empty() {
                let mut hashes = BTreeMap::new();
                if selection.endpoint.remote.is_none() {
                    match digests(config, &selection.endpoint, snapshot, &options.hashes).await {
                        Ok(values) => {
                            for (hash, value) in options.hashes.iter().zip(values) {
                                hashes.insert(hash.name().into(), value);
                            }
                        }
                        Err(error) => {
                            eprintln!("{}: failed to read hashes: {error:#}", snapshot.key)
                        }
                    }
                } else {
                    for hash in &options.hashes {
                        match crate::hashing::backend(config, &selection.endpoint, snapshot, *hash)
                            .await
                        {
                            Ok(Some(value)) if !value.is_empty() => {
                                hashes.insert(hash.name().into(), value);
                            }
                            Ok(None) if !options.all_hashes => {
                                eprintln!("{}: hash type not supported by backend", snapshot.key)
                            }
                            Err(error) => {
                                eprintln!("{}: failed to read hash: {error:#}", snapshot.key)
                            }
                            _ => (),
                        }
                    }
                }
                if !hashes.is_empty() {
                    item.hashes = Some(hashes);
                }
            }
            entries.insert((item.path.clone(), false), item);
        }
        if !options.files_only && selection.file.is_none() {
            let components: Vec<_> = snapshot.key.split('/').collect();
            for n in 1..components.len() {
                if !options.recursive && n > 1 {
                    break;
                }
                let path = components[..n].join("/");
                entries.entry((path.clone(), true)).or_insert_with(|| {
                    directory_item(path, "0001-01-01T00:00:00Z".into(), options)
                });
            }
        }
    }
    // Object stores have virtual directories. Local directories also include empty ones.
    if !options.files_only && selection.file.is_none() && selection.endpoint.remote.is_none() {
        let root = std::path::Path::new(&selection.endpoint.root);
        let depth = if options.recursive { usize::MAX } else { 1 };
        for entry in walkdir::WalkDir::new(root)
            .min_depth(1)
            .max_depth(depth)
            .follow_links(false)
        {
            let entry = entry?;
            ensure!(!entry.file_type().is_symlink(), "symlinks require compat");
            if entry.file_type().is_dir() {
                let path = entry
                    .path()
                    .strip_prefix(root)?
                    .to_str()
                    .context("non-UTF8 directory")?
                    .replace(std::path::MAIN_SEPARATOR, "/");
                let metadata = entry.metadata()?;
                let modified = chrono::DateTime::<Local>::from(metadata.modified()?)
                    .to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
                let mut item = directory_item(path.clone(), modified, options);
                item.size = i64::try_from(metadata.len()).context("directory size overflow")?;
                entries.insert((path, true), item);
            }
        }
    }
    if !options.files_only
        && selection.file.is_none()
        && selection.endpoint.remote.as_ref().is_some_and(|name| {
            matches!(
                config.service(name),
                Some(
                    crate::native::ServiceConfig::Webdav { .. }
                        | crate::native::ServiceConfig::Ftp { .. }
                        | crate::native::ServiceConfig::Sftp { .. }
                )
            )
        })
    {
        let store = config.store(&selection.endpoint)?;
        let mut pending = vec![None];
        let mut visited = std::collections::BTreeSet::new();
        while let Some(prefix) = pending.pop() {
            for path in store
                .list_with_delimiter(prefix.as_ref())
                .await?
                .common_prefixes
            {
                if path.as_ref().is_empty() || !visited.insert(path.to_string()) {
                    continue;
                }
                entries.entry((path.to_string(), true)).or_insert_with(|| {
                    directory_item(path.to_string(), "0001-01-01T00:00:00Z".into(), options)
                });
                if options.recursive {
                    pending.push(Some(path));
                }
            }
        }
    }
    Ok(entries
        .into_values()
        .filter(|item| !item.is_dir || config.filter.directory(&item.path))
        .collect())
}

pub async fn stat(config: &Config, input: &str, options: &Options) -> Result<Option<Item>> {
    ensure!(
        !(options.files_only && options.dirs_only),
        "files-only and dirs-only are mutually exclusive"
    );
    let selection = native_selection(config, input).await?;
    if selection.file.is_some() {
        return Ok(items(config, input, options).await?.into_iter().next());
    }
    if options.files_only {
        return Ok(None);
    }
    config
        .store(&selection.endpoint)?
        .list_with_delimiter(None)
        .await?;
    // StatJSON in upstream represents the selected filesystem root as a synthetic directory.
    Ok(Some(directory_item(
        String::new(),
        Local::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true),
        options,
    )))
}

#[derive(Debug, Serialize)]
pub struct Size {
    pub count: usize,
    pub bytes: u64,
    pub sizeless: u64,
    pub fs: String,
}
impl Size {
    pub fn human(&self) -> String {
        fn scaled(value: u64, base: u64, suffixes: &[&str]) -> (String, String) {
            let mut unit = 0;
            let mut divisor = 1u64;
            while unit + 1 < suffixes.len() && value / divisor >= base {
                unit += 1;
                divisor *= base;
            }
            let number = value as f64 / divisor as f64;
            (
                if number.fract() == 0.0 {
                    format!("{number:.0}")
                } else {
                    format!("{number:.3}")
                },
                suffixes[unit].into(),
            )
        }
        let (count, suffix) = scaled(self.count as u64, 1000, &["", "k", "M", "G", "T", "P", "E"]);
        let count = if suffix.is_empty() {
            count
        } else {
            format!("{count}{suffix} ({})", self.count)
        };
        let (bytes, suffix) = scaled(self.bytes, 1024, &["", "Ki", "Mi", "Gi", "Ti", "Pi", "Ei"]);
        format!(
            "Total objects: {count}\nTotal size: {bytes} {suffix}B ({} Byte)",
            self.bytes
        )
    }
}
pub async fn size(config: &Config, input: &str) -> Result<Size> {
    let selected = native_selection(config, input).await?;
    let snapshots = source::objects(config, &selected, false).await?;
    Ok(Size {
        count: snapshots.len(),
        bytes: snapshots.iter().try_fold(0u64, |sum, s| {
            sum.checked_add(s.size).context("size overflow")
        })?,
        sizeless: 0,
        fs: input.into(),
    })
}

/// Snapshot-checked full reads, shared by hashsum and JSON hashes.
pub async fn digest(
    config: &Config,
    endpoint: &Endpoint,
    snapshot: &Snapshot,
    hash: Hash,
) -> Result<String> {
    digests(config, endpoint, snapshot, &[hash])
        .await?
        .into_iter()
        .next()
        .context("hash result missing")
}
/// A local JSON hash listing reads each file once for all requested algorithms.
async fn digests(
    config: &Config,
    endpoint: &Endpoint,
    snapshot: &Snapshot,
    hashes: &[Hash],
) -> Result<Vec<String>> {
    storage::validate_local_key(endpoint, &snapshot.key)?;
    let store = config.store(endpoint)?;
    let path = Path::parse(&snapshot.key)?;
    let result = store
        .get_opts(
            &path,
            GetOptions {
                if_match: snapshot.etag.clone(),
                version: snapshot.version.clone(),
                ..Default::default()
            },
        )
        .await?;
    engine::unchanged(snapshot, &result.meta)?;
    let mut input = result.into_stream();
    let mut states = hashes.iter().map(|h| h.start()).collect::<Vec<_>>();
    let mut size = 0u64;
    while let Some(chunk) = input.try_next().await? {
        size += chunk.len() as u64;
        for h in &mut states {
            h.update(&chunk);
        }
    }
    ensure!(size == snapshot.size, "source length changed while hashing");
    engine::unchanged(snapshot, &store.head(&path).await?)?;
    Ok(states
        .into_iter()
        .map(|s| hex::encode(s.finish()))
        .collect())
}

#[derive(Debug, Default)]
pub struct CatOptions {
    pub head: Option<u64>,
    pub tail: Option<u64>,
    pub offset: i64,
    pub count: Option<u64>,
    pub separator: String,
}
pub async fn cat<W: AsyncWrite + Unpin>(
    config: &Config,
    input: &str,
    options: &CatOptions,
    output: &mut W,
) -> Result<()> {
    ensure!(
        usize::from(options.head.is_some())
            + usize::from(options.tail.is_some())
            + usize::from(options.offset != 0 || options.count.is_some())
            <= 1,
        "use either head, tail, or offset/count"
    );
    let selected = native_selection(config, input).await?;
    let store = config.store(&selected.endpoint)?;
    for snapshot in source::objects(config, &selected, false).await? {
        storage::validate_local_key(&selected.endpoint, &snapshot.key)?;
        let path = Path::parse(&snapshot.key)?;
        engine::unchanged(&snapshot, &store.head(&path).await?)?;
        let (offset, count) = if let Some(head) = options.head {
            (0, Some(head))
        } else if let Some(tail) = options.tail {
            (snapshot.size.saturating_sub(tail), None)
        } else {
            (
                if options.offset < 0 {
                    snapshot.size.saturating_sub(options.offset.unsigned_abs())
                } else {
                    options.offset as u64
                },
                options.count,
            )
        };
        let start = offset.min(snapshot.size);
        let end = count.map_or(snapshot.size, |n| {
            start.saturating_add(n).min(snapshot.size)
        });
        if start < end {
            let result = store
                .get_opts(
                    &path,
                    GetOptions {
                        if_match: snapshot.etag.clone(),
                        version: snapshot.version.clone(),
                        range: Some(GetRange::Bounded(start..end)),
                        ..Default::default()
                    },
                )
                .await?;
            engine::unchanged(&snapshot, &result.meta)?;
            let mut stream = result.into_stream();
            while let Some(chunk) = stream.try_next().await? {
                output.write_all(&chunk).await?;
            }
        }
        engine::unchanged(&snapshot, &store.head(&path).await?)?;
        // Upstream appends the separator after every file, including the final file.
        output.write_all(options.separator.as_bytes()).await?;
    }
    output.flush().await?;
    Ok(())
}

pub fn formatted(item: &Item, format: &str, separator: &str, dir_slash: bool) -> Result<String> {
    let mut fields = Vec::new();
    for field in format.chars() {
        fields.push(match field {
            'p' => format!(
                "{}{}",
                item.path,
                if item.is_dir && dir_slash { "/" } else { "" }
            ),
            // Upstream lsf normalizes directory size, while lsjson preserves backend size.
            's' => {
                if item.is_dir {
                    "-1".into()
                } else {
                    item.size.to_string()
                }
            }
            't' => DateTime::parse_from_rfc3339(&item.mod_time)?
                .with_timezone(&Local)
                .format("%Y-%m-%d %H:%M:%S")
                .to_string(),
            'm' => item.mime_type.clone(),
            _ => bail!("native lsf format supports p, s, t and m"),
        });
    }
    Ok(fields.join(separator))
}
