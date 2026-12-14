//! Cloud bucket inventories select objects through a Manifest, never by a source LIST.
//! All referenced report bytes are verified and all rows staged before activation.
use crate::{model::*, queue::Queue, source, storage::Config};
use anyhow::{Context, Result, ensure};
use futures::{StreamExt, TryStreamExt};
use md5::{Digest, Md5};
use object_store::{GetOptions, path::Path};
use serde::{Deserialize, Serialize};
use std::{
    io::{Read, Seek, SeekFrom, Write},
    sync::Arc,
};
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub manifest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root: Option<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receipt {
    pub manifest: String,
    pub sha256: String,
    pub report_files: usize,
    pub rows: u64,
    pub selected: u64,
    pub skipped: u64,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Manifest {
    pub(crate) file_format: String,
    pub(crate) file_schema: String,
    #[serde(default)]
    pub(crate) source_bucket: Option<String>,
    #[serde(default)]
    pub(crate) source_appid: Option<String>,
    #[serde(default)]
    pub(crate) destination_bucket: Option<String>,
    pub(crate) files: Vec<Report>,
    #[serde(default)]
    pub(crate) destination_appid: Option<String>,
}
#[derive(Deserialize)]
pub(crate) struct Report {
    #[serde(alias = "Key")]
    pub(crate) key: String,
    #[serde(default, rename = "inventoriedRecord", alias = "InventoriedRecord")]
    pub(crate) records: Option<serde_json::Value>,
    #[serde(default, alias = "Size")]
    pub(crate) size: Option<serde_json::Value>,
    #[serde(
        default,
        rename = "MD5checksum",
        alias = "md5Checksum",
        alias = "md5checksum",
        alias = "MD5Checksum"
    )]
    pub(crate) md5: Option<String>,
}
#[derive(Debug)]
pub(crate) struct Row {
    pub(crate) bucket: Option<String>,
    pub(crate) appid: Option<String>,
    pub(crate) key: String,
    pub(crate) size: Option<u64>,
    pub(crate) etag: Option<String>,
    pub(crate) version: Option<String>,
    pub(crate) skip: bool,
}
pub(crate) fn column(value: &str) -> String {
    let value: String = value
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect();
    match value.as_str() {
        "bucketname" => "bucket".into(),
        "objkey" | "objectkey" => "key".into(),
        "deletemarker" => "isdeletemarker".into(),
        _ => value,
    }
}
pub(crate) fn decode(value: &str) -> Result<String> {
    // Inventory keys use URL encoding; form-style '+' represents a space.
    let mut bytes = Vec::with_capacity(value.len());
    let input = value.as_bytes();
    let mut i = 0;
    while i < input.len() {
        match input[i] {
            b'%' => {
                ensure!(i + 2 < input.len(), "invalid inventory key encoding");
                bytes.push(u8::from_str_radix(
                    std::str::from_utf8(&input[i + 1..i + 3])?,
                    16,
                )?);
                i += 3;
            }
            b'+' => {
                bytes.push(b' ');
                i += 1;
            }
            b => {
                bytes.push(b);
                i += 1;
            }
        }
    }
    Ok(String::from_utf8(bytes)?)
}
pub(crate) fn bucket(value: &str) -> String {
    value
        .rsplit(":::")
        .next()
        .unwrap_or(value)
        .trim_start_matches("obs://")
        .trim_start_matches("s3://")
        .trim_end_matches('/')
        .into()
}
pub(crate) fn number(value: &serde_json::Value) -> Result<u64> {
    value
        .as_u64()
        .or_else(|| value.as_str().and_then(|s| s.parse().ok()))
        .context("invalid inventory report size")
}
fn boolean(value: &str) -> Result<bool> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "1" => Ok(true),
        "false" | "0" | "" => Ok(false),
        _ => anyhow::bail!("invalid inventory version/delete flag"),
    }
}
pub(crate) fn parse_row(record: &csv::StringRecord, schema: &[String]) -> Result<Row> {
    parse_csv_row(record, schema, false)
}
pub(crate) fn parse_csv_row(
    record: &csv::StringRecord,
    schema: &[String],
    raw: bool,
) -> Result<Row> {
    ensure!(
        record.len() == schema.len(),
        "inventory row column count differs from fileSchema"
    );
    let get = |name: &str| {
        schema
            .iter()
            .position(|s| s == name)
            .and_then(|i| record.get(i))
    };
    let key = get("key").context("inventory Key column missing")?;
    let key = if raw { key.to_owned() } else { decode(key)? };
    let version = get("versionid")
        .filter(|s| !s.is_empty() && *s != "null")
        .map(String::from);
    let latest = get("islatest")
        .filter(|s| !s.is_empty())
        .map(boolean)
        .transpose()?;
    let skip = get("isdeletemarker")
        .map(boolean)
        .transpose()?
        .unwrap_or(false)
        || latest.is_some_and(|v| !v)
        || key.ends_with('/');
    ensure!(
        skip || version.is_none() || latest.is_some(),
        "versioned inventory needs IsLatest to choose current objects"
    );
    Ok(Row {
        bucket: get("bucket").filter(|s| !s.is_empty()).map(bucket),
        appid: get("appid").filter(|s| !s.is_empty()).map(String::from),
        key,
        size: get("size")
            .filter(|s| !s.is_empty())
            .map(str::parse)
            .transpose()?,
        etag: get("etag").filter(|s| !s.is_empty()).map(String::from),
        version,
        skip,
    })
}
pub(crate) async fn fetch(
    config: &Config,
    endpoint: &Endpoint,
    key: &str,
    max: Option<u64>,
) -> Result<(std::fs::File, u64, String, String)> {
    use sha2::Sha256;
    crate::storage::validate_key(key, false)?;
    crate::storage::validate_local_key(endpoint, key)?;
    let object = source::stat(config, endpoint, key, config.is_bridge(endpoint))
        .await?
        .context("inventory input not found")?;
    ensure!(
        max.is_none_or(|max| object.size <= max),
        "inventory control file exceeds size limit"
    );
    let mut file = tempfile::tempfile()?;
    let mut md5 = Md5::new();
    let mut sha = Sha256::new();
    let mut size = 0u64;
    if config.is_bridge(endpoint) {
        crate::bridge::spool(config, endpoint, key, &file).await?;
        file.seek(SeekFrom::Start(0))?;
        let mut buffer = [0u8; 64 * 1024];
        loop {
            let n = file.read(&mut buffer)?;
            if n == 0 {
                break;
            }
            md5.update(&buffer[..n]);
            sha.update(&buffer[..n]);
            size += n as u64;
        }
    } else {
        let result = config
            .store(endpoint)?
            .get_opts(
                &Path::parse(key)?,
                GetOptions {
                    if_match: object.etag.clone(),
                    version: object.version.clone(),
                    ..Default::default()
                },
            )
            .await?;
        crate::engine::unchanged(&object, &result.meta)?;
        let mut input = result.into_stream();
        while let Some(bytes) = input.try_next().await? {
            size = size
                .checked_add(bytes.len() as u64)
                .context("inventory input size overflow")?;
            ensure!(
                max.is_none_or(|limit| size <= limit),
                "inventory control file exceeds size limit"
            );
            md5.update(&bytes);
            sha.update(&bytes);
            file.write_all(&bytes)?;
        }
    }
    ensure!(size == object.size, "inventory input length changed");
    let current = source::stat(config, endpoint, key, config.is_bridge(endpoint))
        .await?
        .context("inventory input disappeared")?;
    crate::comparison::unchanged(&object, &current)?;
    file.seek(SeekFrom::Start(0))?;
    Ok((
        file,
        size,
        hex::encode(md5.finalize()),
        hex::encode(sha.finalize()),
    ))
}
pub(crate) fn report_root(
    config: &Config,
    selected: &source::Selection,
    spec: &Spec,
) -> Result<Endpoint> {
    let mut ep = selected.endpoint.clone();
    if let Some(root) = &spec.root {
        ep = config.endpoint(root, false)?;
    } else if ep.remote.is_some() {
        ep.root.clear();
    }
    Ok(ep)
}
pub(crate) fn source_bucket(config: &Config, ep: &Endpoint) -> Option<String> {
    let name = ep.remote.as_ref()?;
    if let Ok(remote) = config.remote(name) {
        return Some(remote.bucket);
    }
    match config.service(name) {
        Some(crate::native::ServiceConfig::TosNative { bucket, .. }) => Some(bucket),
        Some(crate::native::ServiceConfig::Gcs(cfg)) => Some(cfg.bucket),
        _ => None,
    }
}
pub(crate) fn same_bucket(a: &str, b: &str, appid: Option<&str>) -> bool {
    a == b || appid.is_some_and(|id| format!("{a}-{id}") == b || format!("{b}-{id}") == a)
}
impl Manifest {
    // COS exports may put the account ID only in report rows. Such a
    // manifest needs at least one independently checked row, even for sync.
    pub(crate) fn source_identified(&self, config: &Config, source: &Endpoint) -> Result<bool> {
        let Some(actual) = source_bucket(config, source) else {
            return Ok(true);
        };
        let Some(declared) = self.source_bucket.as_deref().map(bucket) else {
            return Ok(false);
        };
        if same_bucket(&declared, &actual, self.source_appid.as_deref()) {
            return Ok(true);
        }
        let row_appid = self.source_appid.is_none()
            && self
                .file_schema
                .split(',')
                .any(|name| column(name) == "appid")
            && actual
                .strip_prefix(&format!("{declared}-"))
                .is_some_and(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()));
        ensure!(
            row_appid,
            "Manifest source bucket differs from selected source"
        );
        Ok(false)
    }
}
fn forbidden(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<object_store::Error>(),
        Some(object_store::Error::PermissionDenied { .. })
    )
}

pub(crate) async fn verify_sidecar(
    config: &Config,
    endpoint: &Endpoint,
    manifest: &str,
    md5: &str,
) -> Result<()> {
    let Some(stem) = manifest.strip_suffix(".json") else {
        return Ok(());
    };
    let key = format!("{stem}.checksum");
    match source::stat(config, endpoint, &key, config.is_bridge(endpoint)).await {
        Ok(None) => return Ok(()),
        Err(error) if forbidden(&error) => {
            // Services can return 403 for an absent sibling to a reader without LIST.
            eprintln!("optional Manifest checksum unavailable: {key}");
            return Ok(());
        }
        result => {
            result?;
        }
    }
    let (mut bytes, _, _, _) = fetch(config, endpoint, &key, Some(4096)).await?;
    let mut text = String::new();
    bytes.read_to_string(&mut text)?;
    ensure!(
        text.trim().eq_ignore_ascii_case(md5),
        "inventory Manifest checksum mismatch"
    );
    Ok(())
}

// The input list is control data. A sync must not schedule its deletion,
// and streaming copies must not overwrite files still waiting to be read.
pub(crate) fn protect_input(config: &Config, plan: &Plan, input: &Endpoint) -> Result<()> {
    if plan.mode != Mode::Check {
        ensure!(
            !config.endpoints_overlap(input, &plan.destination_scope())?,
            "list or inventory input overlaps the destination"
        );
    }
    if plan.mode.is_move() {
        ensure!(
            !config.endpoints_overlap(input, &plan.source_scope())?,
            "list or inventory input overlaps a move source"
        );
    }
    Ok(())
}

pub(crate) fn protect_manifest(
    config: &Config,
    plan: &Plan,
    manifest: &Manifest,
    reports: &Endpoint,
) -> Result<()> {
    // Check every reference before publishing even the first report. Check
    // both spellings because a vendor may URL-encode the whole key.
    for report in &manifest.files {
        let key = &report.key;
        crate::storage::validate_key(key, false)?;
        protect_input(config, plan, &reports.scoped(Some(key)))?;
        if (key.contains('%') || key.contains('+'))
            && let Ok(decoded) = decode(key)
            && decoded != *key
        {
            crate::storage::validate_key(&decoded, false)?;
            protect_input(config, plan, &reports.scoped(Some(&decoded)))?;
        }
    }
    Ok(())
}

pub(crate) async fn report_key(config: &Config, endpoint: &Endpoint, key: &str) -> Result<String> {
    crate::storage::validate_key(key, false)?;
    crate::storage::validate_local_key(endpoint, key)?;
    // OBS encodes the entire reference, while other providers can have literal
    // percent signs in their report names. Exporting the inventory to another
    // store must not change how its references are interpreted.
    match source::stat(config, endpoint, key, config.is_bridge(endpoint)).await {
        Ok(Some(_)) => Ok(key.to_owned()),
        Ok(None) => decode(key),
        Err(error) if forbidden(&error) && key.contains('%') => {
            let decoded = decode(key)?;
            ensure!(decoded != key, "{error}");
            Ok(decoded)
        }
        Err(error) => Err(error),
    }
}
pub async fn plan(config: &Config, source: &str, destination: &str, mode: Mode) -> Result<Plan> {
    let tmp = tempfile::tempdir()?;
    let q = Arc::new(Queue::open(&tmp.path().join("inventory.db"), 1000, 1)?);
    let submitted = submit(q.clone(), config.clone(), source, destination, mode).await?;
    q.materialize(&submitted.job_id)
}
pub async fn submit(
    queue: Arc<Queue>,
    config: Config,
    source_input: &str,
    destination: &str,
    mode: Mode,
) -> Result<crate::manifest::Submitted> {
    let spec = config
        .inventory
        .as_ref()
        .context("inventory manifest option missing")?;
    ensure!(
        config
            .transfer
            .check
            .as_ref()
            .is_none_or(|s| s.checkfile.is_none()),
        "bucket inventory cannot also be a SUM check source"
    );
    let mut controls = config.clone();
    controls.inventory = None;
    controls.filter = Default::default();
    let selected = source::resolve(&controls, &spec.manifest).await?;
    let manifest_key = selected
        .file
        .as_deref()
        .context("inventory manifest must be a file")?;
    let (mut file, _, manifest_md5, manifest_sha256) = fetch(
        &controls,
        &selected.endpoint,
        manifest_key,
        Some(64 * 1024 * 1024),
    )
    .await?;
    let manifest: Manifest =
        serde_json::from_reader(&mut file).context("invalid bucket inventory Manifest JSON")?;
    ensure!(
        manifest.file_format.eq_ignore_ascii_case("CSV"),
        "inventory format {} is not supported; export CSV or CSV.gz",
        manifest.file_format
    );
    let schema = manifest
        .file_schema
        .split(',')
        .map(|s| column(s.trim()))
        .collect::<Vec<_>>();
    ensure!(
        schema.iter().filter(|s| s.as_str() == "key").count() == 1,
        "inventory schema requires exactly one Key column"
    );
    let mut unique = std::collections::HashSet::new();
    ensure!(
        schema.iter().all(|s| !s.is_empty() && unique.insert(s)),
        "duplicate or empty inventory schema column"
    );
    let reports = report_root(&controls, &selected, spec)?;
    if let Some(wanted) = &manifest.destination_bucket
        && let Some(actual) = source_bucket(&config, &reports)
    {
        ensure!(
            same_bucket(
                &bucket(wanted),
                &actual,
                manifest.destination_appid.as_deref()
            ),
            "Manifest destination bucket differs from inventory location"
        );
    }
    verify_sidecar(&controls, &selected.endpoint, manifest_key, &manifest_md5).await?;
    let source_input = if source::is_remote(source_input) {
        format!("{}/", source_input.trim_end_matches('/'))
    } else {
        source_input.into()
    };
    let (mut header, source, target) =
        crate::engine::prepare(&config, &source_input, destination, mode).await?;
    ensure!(
        source.file.is_none() && target.file.is_none(),
        "bucket inventory migration requires directory/prefix endpoints"
    );
    protect_input(&controls, &header, &selected.scope())?;
    protect_manifest(&controls, &header, &manifest, &reports)?;
    let identified = manifest.source_identified(&config, &source.endpoint)?;
    header.inventory = Some(Receipt {
        manifest: spec.manifest.clone(),
        sha256: manifest_sha256,
        report_files: manifest.files.len(),
        rows: 0,
        selected: 0,
        skipped: 0,
    });
    let mut planning = queue.begin_planning(&config, header).await?;
    let result: Result<()> = async {
        let selector = RowSelector::new(&config, &source);
        let mut report_keys = std::collections::HashSet::new();
        for mut report in manifest.files {
            report.key = report_key(&controls, &reports, &report.key).await?;
            let rows_before = planning.header.inventory.as_ref().unwrap().rows;
            ensure!(
                report_keys.insert(report.key.clone()),
                "duplicate inventory report file"
            );
            let (mut bytes, size, md5, _) = fetch(&controls, &reports, &report.key, None).await?;
            if let Some(expected) = report.size {
                ensure!(
                    number(&expected)? == size,
                    "inventory report size mismatch: {}",
                    report.key
                );
            }
            if let Some(expected) = report.md5.filter(|s| !s.is_empty()) {
                ensure!(
                    expected.eq_ignore_ascii_case(&md5),
                    "inventory report MD5 mismatch: {}",
                    report.key
                );
            }
            let mut magic = [0; 2];
            let read = bytes.read(&mut magic)?;
            bytes.seek(SeekFrom::Start(0))?;
            ensure!(
                !report.key.ends_with(".gz") || read == 2 && magic == [0x1f, 0x8b],
                "inventory .gz file has no gzip header"
            );
            let reader: Box<dyn Read + Send> = if read == 2 && magic == [0x1f, 0x8b] {
                Box::new(flate2::read::MultiGzDecoder::new(bytes))
            } else {
                Box::new(bytes)
            };
            let (tx, rx) = tokio::sync::mpsc::channel(128);
            let columns = schema.clone();
            let parser = tokio::task::spawn_blocking(move || -> Result<()> {
                let mut csv = csv::ReaderBuilder::new()
                    .has_headers(false)
                    .flexible(false)
                    .from_reader(reader);
                for record in csv.records() {
                    let row = record
                        .map_err(anyhow::Error::from)
                        .and_then(|r| parse_row(&r, &columns));
                    let failed = row.is_err();
                    if tx.blocking_send(row).is_err() {
                        return Ok(());
                    }
                    if failed {
                        return Ok(());
                    }
                }
                Ok(())
            });
            let parsed: Result<()> = async {
                let mut batch = Vec::with_capacity(128);
                let mut selected = selector.rows(
                    rx,
                    RowOptions {
                        declared: manifest.source_bucket.as_deref(),
                        appid: manifest.source_appid.as_deref(),
                        ..Default::default()
                    },
                );
                while let Some(item) = selected.try_next().await? {
                    let audit = planning.header.inventory.as_mut().unwrap();
                    audit.rows += 1;
                    let Some(object) = item else {
                        audit.skipped += 1;
                        continue;
                    };
                    audit.selected += 1;
                    batch.push(object);
                    if batch.len() == 128 {
                        planning
                            .append(true, std::mem::replace(&mut batch, Vec::with_capacity(128)))
                            .await?;
                    }
                }
                if !batch.is_empty() {
                    planning.append(true, batch).await?;
                }
                Ok(())
            }
            .await;
            parser.await??;
            parsed?;
            if let Some(expected) = report.records {
                ensure!(
                    number(&expected)?
                        == planning.header.inventory.as_ref().unwrap().rows - rows_before,
                    "inventory report row count mismatch"
                );
            }
        }
        ensure!(
            identified || planning.header.inventory.as_ref().unwrap().rows > 0,
            "empty inventory does not identify its source bucket"
        );
        if matches!(mode, Mode::Sync | Mode::Check) {
            let mut listing = crate::manifest::objects(
                &config,
                &target,
                config.is_bridge(&target.endpoint),
                true,
            )
            .await?;
            let mut batch = Vec::with_capacity(128);
            while let Some(object) = listing.try_next().await? {
                let include = if mode == Mode::Sync && config.filter.spec().delete_excluded {
                    config.filter.within_depth(&object.key)
                } else {
                    crate::modtime::selected(&config, &target.endpoint, &object).await?
                };
                if include {
                    batch.push(object);
                }
                if batch.len() == 128 {
                    planning
                        .append(
                            false,
                            std::mem::replace(&mut batch, Vec::with_capacity(128)),
                        )
                        .await?;
                }
            }
            if !batch.is_empty() {
                planning.append(false, batch).await?;
            }
        }
        Ok(())
    }
    .await;
    if let Err(error) = result {
        planning.abort().await?;
        return Err(error);
    }
    planning.finish().await
}

#[derive(Default)]
pub(crate) struct RowOptions<'a> {
    pub declared: Option<&'a str>,
    pub appid: Option<&'a str>,
    pub relative: bool,
    pub standalone: bool,
    pub text: bool,
}

// Share the client and connection pool across all reports in this scan.
// Local files and external bridge processes retain sequential metadata reads.
pub(crate) struct RowSelector<'a> {
    config: &'a Config,
    selection: &'a source::Selection,
    bucket: Option<String>,
    store: tokio::sync::OnceCell<Arc<dyn object_store::ObjectStore>>,
}
impl<'a> RowSelector<'a> {
    pub(crate) fn new(config: &'a Config, selection: &'a source::Selection) -> Self {
        Self {
            config,
            selection,
            bucket: source_bucket(config, &selection.endpoint),
            store: Default::default(),
        }
    }

    pub(crate) fn source_identified(&self, manifest: &Manifest) -> Result<bool> {
        manifest.source_identified(self.config, &self.selection.endpoint)
    }

    // Bounded, ordered lookahead. A late HEAD cannot publish a row past
    // an earlier failed size, ETag, version or bucket check.
    pub(crate) fn rows<'b>(
        &'b self,
        mut rx: tokio::sync::mpsc::Receiver<Result<Row>>,
        options: RowOptions<'b>,
    ) -> impl futures::Stream<Item = Result<Option<Snapshot>>> + 'b {
        let RowOptions {
            declared,
            appid,
            relative,
            standalone,
            text,
        } = options;
        let limit = if self.bucket.is_some() { 8 } else { 1 };
        futures::stream::poll_fn(move |cx| rx.poll_recv(cx))
            .map(move |row| async move {
                let mut row = row?;
                if text && row.key.is_empty() {
                    return Ok(None);
                }
                if standalone && row.bucket.is_none() && declared.is_none() {
                    row.bucket.clone_from(&self.bucket);
                }
                let _permit = self.config.governor.acquire().await;
                self.select(row, declared, appid, relative).await
            })
            .buffered(limit)
    }

    async fn select(
        &self,
        row: Row,
        declared: Option<&str>,
        appid: Option<&str>,
        relative: bool,
    ) -> Result<Option<Snapshot>> {
        let config = self.config;
        let selection = self.selection;
        let id = row.appid.as_deref().or(appid);
        if let (Some(declared), Some(actual)) = (declared, &row.bucket) {
            ensure!(
                same_bucket(&bucket(declared), actual, id),
                "inventory row differs from Manifest source bucket"
            );
        }
        if let Some(expected) = &self.bucket {
            let actual = row
                .bucket
                .as_deref()
                .or(declared)
                .context("inventory lacks source bucket identity")?;
            ensure!(
                same_bucket(&bucket(actual), expected, id),
                "inventory source bucket differs from selected source"
            );
        }
        if row.skip {
            return Ok(None);
        }
        crate::storage::validate_key(&row.key, false)?;
        let key = if !relative
            && selection.endpoint.remote.is_some()
            && !selection.endpoint.root.is_empty()
        {
            let prefix = format!("{}/", selection.endpoint.root.trim_end_matches('/'));
            let Some(key) = row.key.strip_prefix(&prefix) else {
                return Ok(None);
            };
            key.to_owned()
        } else {
            row.key
        };
        crate::storage::validate_key(&key, false)?;
        if !config.filter.remote(&key) || !config.filter.within_depth(&key) {
            return Ok(None);
        }
        let object = if self.bucket.is_some() {
            let store = self
                .store
                .get_or_try_init(|| async { config.store(&selection.endpoint) })
                .await?;
            source::remote_stat(store.as_ref(), &key).await?
        } else {
            source::stat(
                config,
                &selection.endpoint,
                &key,
                config.is_bridge(&selection.endpoint),
            )
            .await?
        }
        .context("inventory source object is missing")?;
        ensure!(
            row.size.is_none_or(|size| size == object.size),
            "inventory source size changed: {key}"
        );
        if let Some(etag) = row.etag {
            ensure!(
                object
                    .etag
                    .as_ref()
                    .is_some_and(|s| s.trim_matches('"') == etag.trim_matches('"')),
                "inventory source ETag changed: {key}"
            );
        }
        if let Some(version) = row.version {
            ensure!(
                object.version.as_deref() == Some(&version),
                "inventory source version changed: {key}"
            );
        }
        if !crate::modtime::selected(config, &selection.endpoint, &object).await? {
            return Ok(None);
        }
        crate::manifest::validate_source_name(
            config,
            &selection.endpoint,
            config.is_bridge(&selection.endpoint),
            &object.key,
        )?;
        Ok(Some(object))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture(root: &std::path::Path, rows: &str) -> Result<(Config, String, String)> {
        let source = root.join("source");
        std::fs::create_dir_all(&source)?;
        std::fs::write(source.join(" raw %2F 中文 "), b"good")?;
        let report = root.join("part.csv");
        std::fs::write(&report, rows)?;
        let manifest = root.join("manifest.json");
        std::fs::write(
            &manifest,
            serde_json::to_vec(
                &serde_json::json!({"sourceBucket":"source","fileFormat":"CSV","fileSchema":"Bucket,Key,Size","files":[{"key":"part.csv","size":rows.len(),"md5Checksum":hex::encode(Md5::digest(rows.as_bytes()))}]}),
            )?,
        )?;
        let config = Config {
            inventory: Some(Spec {
                manifest: manifest.to_string_lossy().into(),
                root: None,
            }),
            transfer: crate::comparison::Spec {
                native_default: true,
                ..Default::default()
            },
            ..Default::default()
        };
        Ok((
            config,
            source.to_string_lossy().into(),
            root.join("target").to_string_lossy().into(),
        ))
    }
    #[test]
    fn vendor_columns_encoding_versions_and_strict_flags() -> Result<()> {
        let schema = [
            "BucketName",
            "ObjKey",
            "Size",
            "VersionId",
            "IsLatest",
            "IsDeleteMarker",
        ]
        .map(column);
        let row = parse_row(
            &csv::StringRecord::from(vec![
                "bucket",
                "dir%2Fraw%252F%2B+%E4%B8%AD%E6%96%87",
                "4",
                "id",
                "TRUE",
                "FALSE",
            ]),
            &schema,
        )?;
        assert_eq!(row.key, "dir/raw%2F+ 中文");
        assert!(!row.skip);
        assert_eq!(row.version.as_deref(), Some("id"));
        assert!(
            parse_row(
                &csv::StringRecord::from(vec!["bucket", "key", "4", "id", "FALSE", "FALSE"]),
                &schema
            )?
            .skip
        );
        assert!(
            parse_row(
                &csv::StringRecord::from(vec!["bucket", "key", "0", "id", "TRUE", "TRUE"]),
                &schema
            )?
            .skip
        );
        assert!(decode("bad%Q0").is_err());
        assert!(decode("bad%FF").is_err());
        assert!(boolean("maybe").is_err());
        assert!(
            !parse_row(
                &csv::StringRecord::from(vec!["bucket", "key", "4", "", "", ""]),
                &schema
            )?
            .skip
        );
        assert!(
            parse_row(
                &csv::StringRecord::from(vec!["bucket", "key", "4", "id", "", ""]),
                &schema
            )
            .is_err()
        );
        assert!(same_bucket("bucket", "bucket-123", Some("123")));
        assert!(!same_bucket("bucket", "bucket-999", Some("123")));
        Ok(())
    }
    #[tokio::test]
    async fn manifest_plan_and_copy_use_only_referenced_objects_and_persist_receipt() -> Result<()>
    {
        let root = tempfile::tempdir()?;
        let (cfg, source, target) = fixture(
            root.path(),
            "source,%20raw%20%252F%20%E4%B8%AD%E6%96%87%20,4\n",
        )?;
        std::fs::write(
            std::path::Path::new(&source).join("not-listed"),
            b"unselected",
        )?;
        let plan = crate::engine::plan(&cfg, &source, &target, Mode::Copy).await?;
        assert_eq!(plan.tasks.len(), 1);
        assert_eq!(plan.tasks[0].object.key, " raw %2F 中文 ");
        assert!(!std::path::Path::new(&target).exists());
        assert_eq!(plan.inventory.as_ref().unwrap().selected, 1);
        assert_eq!(plan.inventory.as_ref().unwrap().rows, 1);
        let q = Arc::new(Queue::open(&root.path().join("queue.db"), 1000, 3)?);
        let submitted = submit(q.clone(), cfg.clone(), &source, &target, Mode::Copy).await?;
        let reopened = q.materialize(&submitted.job_id)?;
        assert_eq!(
            reopened.inventory.unwrap().sha256,
            plan.inventory.as_ref().unwrap().sha256
        );
        crate::engine::run(&Config::default(), &plan, 1).await?;
        assert_eq!(
            std::fs::read(std::path::Path::new(&target).join(" raw %2F 中文 "))?,
            b"good"
        );
        assert!(!std::path::Path::new(&target).join("not-listed").exists());
        Ok(())
    }
    #[tokio::test]
    async fn late_bad_rows_and_hashes_cancel_all_unpublished_inventory_tasks() -> Result<()> {
        let root = tempfile::tempdir()?;
        let mut rows = String::new();
        let source = root.path().join("source");
        std::fs::create_dir(&source)?;
        for i in 0..130 {
            let key = format!("file-{i}");
            std::fs::write(source.join(&key), b"data")?;
            rows.push_str(&format!("source,{key},4\n"));
        }
        rows.push_str("source,../outside,4\n");
        let (cfg, source, target) = fixture(root.path(), &rows)?;
        let q = Arc::new(Queue::open(&root.path().join("queue.db"), 1000, 3)?);
        assert!(
            submit(q.clone(), cfg, &source, &target, Mode::Copy)
                .await
                .is_err()
        );
        assert!(
            q.claim_capabilities(
                0,
                crate::queue::WorkerFeatures {
                    transfer: true,
                    default_comparison: true,
                    ..Default::default()
                }
            )?
            .is_none()
        );
        assert!(!std::path::Path::new(&target).exists());
        let (cfg, source, target) = fixture(
            root.path(),
            "source,%20raw%20%252F%20%E4%B8%AD%E6%96%87%20,4\n",
        )?;
        std::fs::write(root.path().join("part.csv"), b"tampered")?;
        assert!(
            submit(q.clone(), cfg, &source, &target, Mode::Copy)
                .await
                .is_err()
        );
        assert!(!std::path::Path::new(&target).exists());
        Ok(())
    }
}
