use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub directory: String,
    #[serde(default = "auto")]
    pub format: String,
    #[serde(default)]
    pub schema: Option<String>,
    #[serde(default = "auto")]
    pub key_mode: String,
    #[serde(default)]
    pub root: Option<String>,
    #[serde(default)]
    pub only_file: Option<String>,
    #[serde(default)]
    pub raw_keys: bool,
    #[serde(default)]
    pub manifest_source: Option<String>,
}
fn auto() -> String {
    "auto".into()
}
impl Spec {
    pub(crate) fn from_manifest(spec: crate::inventory::Spec) -> Result<Self> {
        let input = spec.manifest;
        let manifest_source = Some(input.clone());
        let (directory, file) = if crate::source::is_remote(&input) {
            let (name, key) = input.split_once(':').context("invalid Manifest location")?;
            let (parent, file) = key.rsplit_once('/').unwrap_or(("", key));
            (format!("{name}:{parent}/"), file.to_owned())
        } else {
            let path = std::path::absolute(input)?;
            (
                path.parent()
                    .context("Manifest parent missing")?
                    .to_str()
                    .context("non-UTF8 path")?
                    .to_owned(),
                path.file_name()
                    .context("Manifest name missing")?
                    .to_str()
                    .context("non-UTF8 filename")?
                    .to_owned(),
            )
        };
        Ok(Self {
            directory,
            format: "manifest".into(),
            schema: None,
            key_mode: "absolute".into(),
            root: spec.root,
            only_file: Some(file),
            raw_keys: false,
            manifest_source,
        })
    }
}

use crate::{
    inventory as inv,
    model::*,
    queue::Planning,
    source::{self, Selection},
    storage::Config,
};
use anyhow::ensure;
use futures::TryStreamExt;
use sha2::{Digest, Sha256};
use std::io::{BufRead, Read, Seek, SeekFrom};
#[derive(Debug, Clone, Serialize, Deserialize)]
struct InputFile {
    endpoint: Endpoint,
    object: Snapshot,
}
fn token(config: &Config, file: &InputFile) -> Result<String> {
    let scoped = file.endpoint.scoped(Some(&file.object.key));
    Ok(hex::encode(Sha256::digest(
        format!("{}|{}", config.identity(&file.endpoint)?, scoped.root).as_bytes(),
    )))
}
impl Spec {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            matches!(self.format.as_str(), "auto" | "keys" | "csv" | "manifest"),
            "list-format must be auto, keys, csv or manifest"
        );
        ensure!(
            matches!(self.key_mode.as_str(), "auto" | "relative" | "absolute"),
            "list-key-mode must be auto, relative or absolute"
        );
        ensure!(
            self.only_file
                .as_ref()
                .is_none_or(|v| !v.is_empty() && !v.contains('/')),
            "invalid Manifest file name"
        );
        if let Some(schema) = &self.schema {
            schema_columns(schema)?;
        }
        Ok(())
    }
}
fn schema_columns(value: &str) -> Result<Vec<String>> {
    schema_fields(value.split(','))
}
fn schema_fields<'a>(fields: impl Iterator<Item = &'a str>) -> Result<Vec<String>> {
    let columns = fields.map(|v| inv::column(v.trim())).collect::<Vec<_>>();
    let mut unique = std::collections::HashSet::new();
    ensure!(
        columns.iter().filter(|v| *v == "key").count() == 1
            && columns.iter().all(|v| !v.is_empty() && unique.insert(v)),
        "list CSV schema needs one Key column and no duplicate/empty columns"
    );
    Ok(columns)
}
fn reader(mut file: std::fs::File, key: &str) -> Result<Box<dyn Read + Send>> {
    let mut magic = [0; 2];
    let read = file.read(&mut magic)?;
    file.seek(SeekFrom::Start(0))?;
    ensure!(
        !key.ends_with(".gz") || read == 2 && magic == [0x1f, 0x8b],
        "list gzip input has no gzip header"
    );
    if read == 2 && magic == [0x1f, 0x8b] {
        Ok(Box::new(flate2::read::MultiGzDecoder::new(file)))
    } else {
        Ok(Box::new(file))
    }
}
struct ReportOptions {
    schema: Option<Vec<String>>,
    text: bool,
    declared: Option<String>,
    appid: Option<String>,
    size: Option<serde_json::Value>,
    md5: Option<String>,
    records: Option<serde_json::Value>,
    defer_headerless: bool,
}
async fn consume(
    planning: &mut Planning,
    controls: &Config,
    selector: &inv::RowSelector<'_>,
    spec: &Spec,
    file: InputFile,
    options: ReportOptions,
) -> Result<u64> {
    let id = token(controls, &file)?;
    let job = planning.job_id().to_owned();
    let queue = planning.queue();
    let current = source::stat(
        controls,
        &file.endpoint,
        &file.object.key,
        controls.is_bridge(&file.endpoint),
    )
    .await?
    .context("list input disappeared")?;
    crate::comparison::unchanged(&file.object, &current)?;
    queue.input(
        &job,
        &id,
        "reading",
        Some(&serde_json::to_string(&file)?),
        0,
    )?;
    let (mut bytes, size, md5, sha256) =
        inv::fetch(controls, &file.endpoint, &file.object.key, None).await?;
    if let Some(expected) = &options.size {
        ensure!(inv::number(expected)? == size, "list report size mismatch");
    }
    if let Some(expected) = &options.md5 {
        ensure!(
            expected.eq_ignore_ascii_case(&md5),
            "list report MD5 mismatch"
        );
    }
    let mut schema = options.schema;
    let mut has_header = false;
    if !options.text && schema.is_none() {
        let mut csv = csv::ReaderBuilder::new()
            .has_headers(false)
            .from_reader(reader(bytes.try_clone()?, &file.object.key)?);
        let header = csv
            .records()
            .next()
            .transpose()?
            .context("CSV input has no header; provide --list-schema");
        match header.and_then(|fields| schema_fields(fields.iter())) {
            Ok(columns) => {
                schema = Some(columns);
                has_header = true;
            }
            Err(_error) if options.defer_headerless => {
                drop(csv);
                queue.input(
                    &job,
                    &id,
                    "deferred",
                    Some(&serde_json::to_string(&file)?),
                    0,
                )?;
                return Ok(0);
            }
            Err(error) => {
                return Err(error.context(
                    "CSV input has no recognized header; provide --list-schema or use a Manifest",
                ));
            }
        }
        drop(csv);
        bytes.seek(SeekFrom::Start(0))?;
    }
    let relative = match spec.key_mode.as_str() {
        "relative" => true,
        "absolute" => false,
        _ => {
            options.text
                || options.declared.is_none()
                    && schema
                        .as_ref()
                        .is_some_and(|s| !s.iter().any(|c| c == "bucket"))
        }
    };
    // Bind the cursor to both file contents and decoding rules. Replay CSV
    // records, not physical lines (quoted fields can have embedded newlines).
    let identity = hex::encode(Sha256::digest(serde_json::to_vec(&(
        &sha256,
        &schema,
        relative,
        options.text,
        &options.declared,
        &options.appid,
    ))?));
    let mut position = crate::resume::ReportPosition::load(planning, &id, &identity)?;
    let skip = usize::try_from(position.rows)?;
    if let Some(audit) = planning.header.inventory.as_mut() {
        audit.rows += position.rows;
        audit.selected += position.selected;
        audit.skipped += position.rows - position.selected;
    }
    let (tx, rx) = tokio::sync::mpsc::channel(128);
    let text = options.text;
    let raw_keys = spec.raw_keys && spec.format != "manifest";
    let input = reader(bytes, &file.object.key)?;
    let parser = tokio::task::spawn_blocking(move || -> Result<()> {
        if text {
            for line in std::io::BufReader::new(input).lines().skip(skip) {
                let row = line.map_err(anyhow::Error::from).map(|key| inv::Row {
                    bucket: None,
                    appid: None,
                    key,
                    size: None,
                    etag: None,
                    version: None,
                    skip: false,
                });
                let failed = row.is_err();
                if tx.blocking_send(row).is_err() || failed {
                    return Ok(());
                }
            }
        } else {
            let schema = schema.context("CSV schema missing")?;
            let mut csv = csv::ReaderBuilder::new()
                .has_headers(has_header)
                .flexible(false)
                .from_reader(input);
            for record in csv.records().skip(skip) {
                let row = record
                    .map_err(anyhow::Error::from)
                    .and_then(|r| inv::parse_csv_row(&r, &schema, raw_keys));
                let failed = row.is_err();
                if tx.blocking_send(row).is_err() || failed {
                    return Ok(());
                }
            }
        }
        Ok(())
    });
    let mut rows = position.rows;
    let mut batch = Vec::with_capacity(128);
    let parsed: Result<()> = async {
        let mut selected = selector.rows(rx, inv::RowOptions {
            declared: options.declared.as_deref(),
            appid: options.appid.as_deref(),
            relative,
            standalone: spec.format != "manifest",
            text,
        });
        let mut flush = tokio::time::interval(std::time::Duration::from_millis(100));
        flush.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        flush.tick().await;
        loop {
            let item = tokio::select! {
                item = selected.try_next() => item?,
                _ = flush.tick(), if !batch.is_empty() => {
                    planning.append_unique(std::mem::replace(&mut batch, Vec::with_capacity(128))).await?;
                    position.rows=rows;
                    position.save(planning,&id)?;
                    continue;
                }
            };
            let Some(item) = item else {break};
            rows += 1;
            if let Some(audit) = planning.header.inventory.as_mut() {
                audit.rows += 1;
            }
            if let Some(object) = item {
                position.selected+=1;
                if let Some(audit) = planning.header.inventory.as_mut() {
                    audit.selected += 1;
                }
                batch.push(object);
                if batch.len() == 128 || planning.source_count() == 0 {
                    planning
                        .append_unique(std::mem::replace(&mut batch, Vec::with_capacity(128)))
                        .await?;
                    position.rows=rows;
                    position.save(planning,&id)?;
                }
            } else if let Some(audit) = planning.header.inventory.as_mut() {
                audit.skipped += 1;
            }
        }
        if !batch.is_empty() {
            planning.append_unique(batch).await?;
        }
        position.rows=rows;
        position.save(planning,&id)?;
        if let Some(expected) = &options.records {
            ensure!(
                inv::number(expected)? == rows,
                "list report row count mismatch"
            );
        }
        Ok(())
    }
    .await;
    parser.await??;
    if let Err(error) = parsed {
        queue.input(&job, &id, "failed", None, rows)?;
        return Err(error);
    }
    queue.input(
        &job,
        &id,
        "done",
        Some(&serde_json::to_string(
            &serde_json::json!({"file":file,"sha256":sha256,"size":size}),
        )?),
        rows,
    )?;
    Ok(rows)
}
async fn manifest(
    planning: &mut Planning,
    controls: &Config,
    selector: &inv::RowSelector<'_>,
    spec: &Spec,
    file: InputFile,
) -> Result<()> {
    let id = token(controls, &file)?;
    let job = planning.job_id().to_owned();
    let queue = planning.queue();
    queue.input(
        &job,
        &id,
        "reading",
        Some(&serde_json::to_string(&file)?),
        0,
    )?;
    let (mut bytes, _, md5, sha256) = inv::fetch(
        controls,
        &file.endpoint,
        &file.object.key,
        Some(64 * 1024 * 1024),
    )
    .await?;
    crate::resume::ReportPosition::load(planning, &id, &sha256)?;
    let manifest: inv::Manifest =
        serde_json::from_reader(&mut bytes).context("invalid list-directory Manifest")?;
    ensure!(
        manifest.file_format.eq_ignore_ascii_case("CSV"),
        "Manifest requires CSV/CSV.gz; Parquet/ORC are unsupported"
    );
    let mut identified = selector.source_identified(&manifest)?;
    let schema = schema_columns(&manifest.file_schema)?;
    inv::verify_sidecar(controls, &file.endpoint, &file.object.key, &md5).await?;
    let mut report_endpoint = file.endpoint.clone();
    if let Some(root) = &spec.root {
        report_endpoint = controls.endpoint(root, false)?;
    } else if report_endpoint.remote.is_some() {
        report_endpoint.root.clear();
    } else if let Some((parent, _)) = file.object.key.rsplit_once('/') {
        report_endpoint.root = std::path::Path::new(&report_endpoint.root)
            .join(parent)
            .to_str()
            .context("non-UTF8 report root")?
            .to_owned();
    }
    if let (Some(expected), Some(actual)) = (
        &manifest.destination_bucket,
        inv::source_bucket(controls, &report_endpoint),
    ) {
        ensure!(
            inv::same_bucket(
                &inv::bucket(expected),
                &actual,
                manifest.destination_appid.as_deref()
            ),
            "Manifest inventory bucket differs from input location"
        );
    }
    inv::protect_manifest(controls, &planning.header, &manifest, &report_endpoint)?;
    if let Some(location) = &spec.manifest_source {
        planning.header.inventory = Some(inv::Receipt {
            manifest: location.clone(),
            sha256: sha256.clone(),
            report_files: manifest.files.len(),
            rows: 0,
            selected: 0,
            skipped: 0,
        });
    }
    let mut seen = std::collections::HashSet::new();
    for report in manifest.files {
        let key = inv::report_key(controls, &report_endpoint, &report.key).await?;
        ensure!(seen.insert(key.clone()), "duplicate report in Manifest");
        let object = source::stat(
            controls,
            &report_endpoint,
            &key,
            controls.is_bridge(&report_endpoint),
        )
        .await?
        .context("Manifest report missing")?;
        let report_file = InputFile {
            endpoint: report_endpoint.clone(),
            object,
        };
        let report_id = token(controls, &report_file)?;
        queue.referenced(&job, &report_id, true)?;
        let mut absolute = spec.clone();
        absolute.key_mode = "absolute".into();
        absolute.format = "manifest".into();
        let rows = consume(
            planning,
            controls,
            selector,
            &absolute,
            report_file,
            ReportOptions {
                schema: Some(schema.clone()),
                text: false,
                declared: manifest.source_bucket.clone(),
                appid: manifest.source_appid.clone(),
                size: report.size,
                md5: report.md5,
                records: report.records,
                defer_headerless: false,
            },
        )
        .await?;
        identified |= rows > 0;
    }
    ensure!(
        identified,
        "empty inventory does not identify its source bucket"
    );
    queue.input(
        &job,
        &id,
        "done",
        Some(&serde_json::to_string(
            &serde_json::json!({"file":file,"sha256":sha256,"kind":"manifest"}),
        )?),
        0,
    )?;
    Ok(())
}
pub(crate) async fn scan(
    mut planning: Planning,
    config: Config,
    source: Selection,
    target: Selection,
    mode: Mode,
) -> Result<crate::manifest::Submitted> {
    let result: Result<()> = async {
        let spec = config
            .list_directory
            .as_ref()
            .context("list-directory input missing")?
            .clone();
        spec.validate()?;
        ensure!(
            source.file.is_none() && target.file.is_none(),
            "list-directory migration requires directory/prefix endpoints"
        );
        let selector = inv::RowSelector::new(&config, &source);
        let mut controls = config.clone();
        controls.filter = Default::default();
        controls.inventory = None;
        controls.list_directory = None;
        let input = if source::is_remote(&spec.directory) {
            format!("{}/", spec.directory.trim_end_matches('/'))
        } else {
            spec.directory.clone()
        };
        let selection = source::resolve(&controls, &input).await?;
        ensure!(
            selection.file.is_none(),
            "list-directory must point to a directory/prefix"
        );
        inv::protect_input(
            &controls,
            &planning.header,
            &selection.endpoint.scoped(spec.only_file.as_deref()),
        )?;
        let queue = planning.queue();
        let job = planning.job_id().to_owned();
        if spec.only_file.is_none() {
            queue.validate_database_location(&controls, &selection.endpoint)?;
        }
        let mut files = if let Some(name) = &spec.only_file {
            let object = source::stat(
                &controls,
                &selection.endpoint,
                name,
                controls.is_bridge(&selection.endpoint),
            )
            .await?
            .context("inventory Manifest missing")?;
            use futures::StreamExt;
            futures::stream::iter([Ok(object)]).boxed()
        } else {
            crate::manifest::objects(
                &controls,
                &selection,
                controls.is_bridge(&selection.endpoint),
                false,
            )
            .await?
        };
        let mut found = 0usize;
        while let Some(object) = files.try_next().await? {
            let key = object.key.to_ascii_lowercase();
            let kind = match spec.format.as_str() {
                "manifest" => {
                    if spec.only_file.is_none() && !key.ends_with(".json") {
                        continue;
                    }
                    "manifest"
                }
                "csv" => "csv",
                "keys" => "keys",
                _ => {
                    if key.ends_with(".checksum") {
                        continue;
                    }
                    if key.ends_with(".json") {
                        "manifest"
                    } else if key.ends_with(".csv") || key.ends_with(".csv.gz") {
                        "csv"
                    } else if key.ends_with(".parquet") || key.ends_with(".orc") {
                        anyhow::bail!("Parquet/ORC list files are unsupported");
                    } else {
                        "keys"
                    }
                }
            };
            found += 1;
            let file = InputFile {
                endpoint: selection.endpoint.clone(),
                object,
            };
            let id = token(&controls, &file)?;
            if kind == "manifest" {
                manifest(&mut planning, &controls, &selector, &spec, file).await?;
                continue;
            }
            if queue.referenced(&job, &id, false)? {
                continue;
            }
            let schema = spec.schema.as_deref().map(schema_columns).transpose()?;
            consume(
                &mut planning,
                &controls,
                &selector,
                &spec,
                file,
                ReportOptions {
                    schema,
                    text: kind == "keys",
                    declared: None,
                    appid: None,
                    size: None,
                    md5: None,
                    records: None,
                    defer_headerless: spec.format == "auto",
                },
            )
            .await?;
        }
        ensure!(found > 0, "list directory contains no supported list files");
        while let Some((id, metadata)) = queue.deferred_input(&job)? {
            if queue.referenced(&job, &id, false)? {
                queue.input(&job, &id, "referenced", None, 0)?;
                continue;
            }
            let file: InputFile = serde_json::from_str(&metadata)?;
            consume(
                &mut planning,
                &controls,
                &selector,
                &spec,
                file,
                ReportOptions {
                    schema: None,
                    text: false,
                    declared: None,
                    appid: None,
                    size: None,
                    md5: None,
                    records: None,
                    defer_headerless: false,
                },
            )
            .await?;
        }
        planning.verify_inputs()?;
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
        planning.abort_error(&format!("{error:#}")).await?;
        return Err(error);
    }
    planning.finish().await
}
