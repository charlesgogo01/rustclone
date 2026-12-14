use crate::{
    model::*,
    storage::{self, Config},
};
use anyhow::{Context, Result, bail, ensure};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::{GetOptions, ObjectStore, ObjectStoreExt, buffered::BufWriter, path::Path};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, sync::Arc};
use tokio::io::AsyncWriteExt;

pub async fn plan(
    config: &Config,
    source_input: &str,
    destination_input: &str,
    mode: Mode,
) -> Result<Plan> {
    if config.inventory.is_some() {
        return crate::inventory::plan(config, source_input, destination_input, mode).await;
    }
    if config
        .transfer
        .check
        .as_ref()
        .is_some_and(|s| s.checkfile.is_some())
    {
        return crate::checksum::plan(config, source_input, destination_input, mode).await;
    }
    let (header, selected, target) = prepare(config, source_input, destination_input, mode).await?;
    let config_digest = header.config_digest.clone();
    let via_bridge = config.is_bridge(&selected.endpoint) || config.is_bridge(&target.endpoint);
    let sources = crate::source::objects(config, &selected, via_bridge).await?;
    // Copy and move workers compare only selected keys. Listing the entire
    // destination here would also require unrelated bucket LIST permission.
    let mut destinations = if !matches!(mode, Mode::Sync | Mode::Check) {
        vec![]
    } else if let Some(key) = &target.file {
        crate::source::stat(config, &target.endpoint, key, via_bridge)
            .await?
            .into_iter()
            .collect()
    } else if target.endpoint.remote.is_none()
        && !std::path::Path::new(&target.endpoint.root).exists()
    {
        vec![]
    } else if via_bridge {
        crate::bridge::list_destination(config, &target.endpoint).await?
    } else {
        storage::list_destination(&config.store(&target.endpoint)?).await?
    };
    if selected.file.is_none() {
        let mut filtered = Vec::with_capacity(destinations.len());
        for item in destinations {
            let include = if mode == Mode::Sync && config.filter.spec().delete_excluded {
                config.filter.within_depth(&item.key)
            } else {
                crate::modtime::selected(config, &target.endpoint, &item).await?
            };
            if include {
                filtered.push(item);
            }
        }
        destinations = filtered;
    }
    let mut keys = HashSet::new();
    let mut local_names: std::collections::HashMap<String, Vec<String>> = Default::default();
    let local_tree = target.endpoint.remote.is_none() && selected.file.is_none();
    let root = std::path::Path::new(&target.endpoint.root);
    for item in &sources {
        crate::manifest::validate_source_name(config, &selected.endpoint, via_bridge, &item.key)?;
        keys.insert(item.key.clone());
        if local_tree {
            let candidates = local_names
                .entry(crate::local_names::folded(&item.key))
                .or_default();
            for other in candidates.iter() {
                ensure!(
                    !crate::local_names::equivalent(root, other, &item.key)?,
                    "source names {other} and {} identify the same destination file",
                    item.key
                );
            }
            candidates.push(item.key.clone());
        }
    }
    let bytes = sources.iter().try_fold(0u64, |sum, s| {
        sum.checked_add(s.size).context("size overflow")
    })?;
    let destination_key = if mode.names_file() && selected.file.is_some() {
        target.file.clone()
    } else {
        None
    };
    let rename_local = mode == Mode::MoveTo
        && selected.file.is_some()
        && crate::local_names::case_rename(&selected.scope(), &target.scope())?;
    let mut tasks: Vec<_> = sources
        .into_iter()
        .map(|object| Task {
            sum_refresh: false,
            expected_sum: None,
            transfer: header.transfer.clone(),
            config_digest: config_digest.clone(),
            source: selected.endpoint.clone(),
            destination: target.endpoint.clone(),
            destination_key: destination_key.clone(),
            object,
            action: if mode == Mode::Check {
                Action::Check
            } else if rename_local {
                Action::RenameLocal
            } else if mode.is_move() {
                Action::MoveCopy
            } else {
                Action::Copy
            },
        })
        .collect();
    // A single-file source limits both sides to the selected name, just like Rclone's file filter.
    if selected.file.is_none() {
        for object in destinations {
            if local_tree
                && !keys.contains(&object.key)
                && let Some(candidates) = local_names.get(&crate::local_names::folded(&object.key))
            {
                let mut matched = false;
                for other in candidates {
                    if crate::local_names::equivalent(root, other, &object.key)? {
                        matched = true;
                        break;
                    }
                }
                if matched {
                    continue;
                }
            }
            if !keys.contains(&object.key) {
                match mode {
                    Mode::Sync => tasks.push(Task {
                        sum_refresh: false,
                        expected_sum: None,
                        transfer: header.transfer.clone(),
                        config_digest: config_digest.clone(),
                        source: selected.endpoint.clone(),
                        destination: target.endpoint.clone(),
                        destination_key: None,
                        object,
                        action: Action::Delete,
                    }),
                    Mode::Check => match &header.transfer.check {
                        Some(check) if check.one_way => (),
                        Some(_) => {
                            let mut task = header.object_task(object, false);
                            task.action = Action::CheckExtra;
                            tasks.push(task);
                        }
                        None => bail!("extra destination object: {}", object.key),
                    },
                    Mode::Copy | Mode::CopyTo | Mode::Move | Mode::MoveTo => (),
                }
            }
        }
    }
    Ok(Plan {
        inventory: None,
        transfer: header.transfer.clone(),
        filters: config
            .filter
            .spec()
            .active()
            .then(|| config.filter.spec().clone()),
        config_digest,
        mode,
        source: selected.endpoint,
        destination: target.endpoint,
        source_key: selected.file,
        destination_key: target.file,
        tasks,
        bytes,
    })
}

pub(crate) async fn prepare(
    config: &Config,
    source_input: &str,
    destination_input: &str,
    mode: Mode,
) -> Result<(Plan, crate::source::Selection, crate::source::Selection)> {
    ensure!(
        mode == Mode::Check || config.transfer.check.is_none(),
        "check policies require check mode"
    );
    let config_digest = config.fingerprint()?;
    let mut selected = if config
        .transfer
        .check
        .as_ref()
        .is_some_and(|s| s.checkfile.is_some())
    {
        let mut source_config = config.clone();
        source_config.filter = crate::filter::Filter::default();
        crate::source::resolve(&source_config, source_input).await?
    } else {
        crate::source::resolve(config, source_input).await?
    };
    let mut target = if mode.names_file() && selected.file.is_some() {
        crate::source::file_target(config, destination_input)?
    } else {
        let endpoint = config.endpoint(destination_input, mode != Mode::Check)?;
        if endpoint.remote.is_some()
            && !endpoint.root.is_empty()
            && !destination_input.ends_with('/')
        {
            let candidate = crate::source::file_target(config, destination_input)?;
            ensure!(
                crate::source::stat(
                    config,
                    &candidate.endpoint,
                    candidate.file.as_deref().unwrap(),
                    config.is_bridge(&endpoint)
                )
                .await?
                .is_none(),
                "destination must be a directory; use copyto to name a file"
            );
        }
        crate::source::Selection {
            endpoint,
            file: if config
                .transfer
                .check
                .as_ref()
                .is_some_and(|s| s.checkfile.is_some())
            {
                None
            } else {
                selected.file.clone()
            },
        }
    };
    config
        .physical_endpoint(&mut selected.endpoint, false)
        .await?;
    config
        .physical_endpoint(&mut target.endpoint, mode != Mode::Check)
        .await?;
    let source = selected.scope();
    // A directory transfer reserves a whole subtree; a file transfer reserves only its target.
    let destination = target.scope();
    ensure!(
        config
            .transfer
            .check
            .as_ref()
            .is_some_and(|s| s.checkfile.is_some())
            || !config.endpoints_overlap(&source, &destination)?
            || mode == Mode::MoveTo
                && selected.file.is_some()
                && crate::local_names::case_rename(&source, &destination)?,
        "source and destination must not overlap"
    );
    let header = Plan {
        inventory: None,
        transfer: config
            .transfer
            .resolved(config, &selected.endpoint, &target.endpoint)
            .await?,
        filters: config
            .filter
            .spec()
            .active()
            .then(|| config.filter.spec().clone()),
        config_digest,
        mode,
        source: selected.endpoint.clone(),
        destination: target.endpoint.clone(),
        source_key: selected.file.clone(),
        destination_key: target.file.clone(),
        tasks: vec![],
        bytes: 0,
    };
    Ok((header, selected, target))
}

pub(crate) fn unchanged(expected: &Snapshot, actual: &object_store::ObjectMeta) -> Result<()> {
    ensure!(
        expected.size == actual.size
            && expected.modified == actual.last_modified.to_rfc3339()
            && expected.etag == actual.e_tag
            // ListObjects does not expose version IDs, even when GET/HEAD does.
            && expected.version.as_ref().is_none_or(|version| actual.version.as_ref() == Some(version)),
        "source or delete target changed since planning: {}",
        expected.key
    );
    Ok(())
}

pub(crate) async fn digest(store: &Arc<dyn ObjectStore>, path: &Path) -> Result<(u64, String)> {
    let mut stream = store.get(path).await?.into_stream();
    let mut hash = Sha256::new();
    let mut size = 0u64;
    while let Some(chunk) = stream.try_next().await? {
        size += chunk.len() as u64;
        hash.update(&chunk);
    }
    Ok((size, hex::encode(hash.finalize())))
}

pub async fn execute(config: &Config, task: &Task) -> Result<()> {
    let outcome = execute_with_journal(config, task, None).await?;
    if let Some(result) = outcome.check_result {
        result.ensure_success()?;
    }
    Ok(())
}

pub(crate) async fn execute_with_journal(
    config: &Config,
    task: &Task,
    journal: Option<&dyn crate::upload::Journal>,
) -> Result<crate::comparison::Outcome> {
    ensure!(
        config.fingerprint()? == task.config_digest,
        "worker configuration differs from the job plan"
    );
    ensure!(
        matches!(
            task.action,
            Action::Copy
                | Action::Check
                | Action::CheckExtra
                | Action::Delete
                | Action::SumCheck
                | Action::SumMissing
        ),
        "move phases require the receipt-aware executor"
    );
    if task
        .transfer
        .check
        .as_ref()
        .is_some_and(|s| s.checkfile.is_some())
    {
        ensure!(
            matches!(
                task.action,
                Action::SumCheck | Action::SumMissing | Action::CheckExtra
            ),
            "invalid SUM task action"
        );
        if task.action != Action::SumMissing {
            storage::validate_key(&task.object.key, false)?;
            storage::validate_local_key(&task.destination, &task.object.key)?;
        }
        let mut execution_config = config.clone();
        execution_config.transfer = task.transfer.clone();
        return crate::checking::execute(&execution_config, task).await;
    }
    storage::validate_key(&task.object.key, false)?;
    storage::validate_local_key(&task.source, &task.object.key)?;
    storage::validate_key(task.target_key(), false)?;
    storage::validate_local_key(&task.destination, task.target_key())?;
    let mut execution_config = config.clone();
    execution_config.transfer = task.transfer.clone();
    let config = &execution_config;
    if task.transfer.check.is_some() {
        return crate::checking::execute(config, task).await;
    }
    let force = match crate::comparison::decide(config, task).await? {
        crate::comparison::Decision::Continue => false,
        crate::comparison::Decision::Force => true,
        crate::comparison::Decision::Skip(outcome) => {
            if let Some(journal) = journal {
                crate::upload::discard(config, task, journal).await?;
            }
            return Ok(*outcome);
        }
    };
    let mut data_task = task.clone();
    if force {
        data_task.transfer.ignore_times = true;
    }
    let task = &data_task;
    if task.transfer.file_jobs.is_some() {
        return crate::filecopy::copy(config, task).await;
    }
    if config.is_bridge(&task.source) || config.is_bridge(&task.destination) {
        let receipt = crate::bridge::execute_verified(config, task).await?;
        return Ok(crate::comparison::Outcome::from_receipt(receipt));
    }
    storage::validate_key(&task.object.key, false)?;
    storage::validate_local_key(&task.source, &task.object.key)?;
    storage::validate_key(task.target_key(), false)?;
    storage::validate_local_key(&task.destination, task.target_key())?;
    let key = Path::parse(&task.object.key)?;
    let destination_key = Path::parse(task.target_key())?;
    if task.action == Action::Copy && task.destination.remote.is_none() {
        std::fs::create_dir_all(&task.destination.root)?;
    }
    let dst = config.store(&task.destination)?;
    if task.action == Action::Delete {
        match dst.head(&key).await {
            Ok(meta) => {
                unchanged(&task.object, &meta)?;
                crate::cluster::before_publish().await?;
                dst.delete(&key).await?;
            }
            Err(object_store::Error::NotFound { .. }) => (),
            Err(e) => return Err(e.into()),
        }
        return Ok(crate::comparison::Outcome::default());
    }
    let src = config.store(&task.source)?;
    if task.action == Action::Copy
        && let Some(journal) = journal
        && let Some((backend, path)) = crate::upload::backend(config, task)?
    {
        let attributes = if task.transfer.native_default {
            let time = crate::modtime::read(config, &task.source, &task.object).await?;
            crate::modtime::upload_attributes(config, task, &time).await?
        } else {
            Default::default()
        };
        return crate::upload::copy(task, src, dst, backend, path, journal, attributes)
            .await
            .map(crate::comparison::Outcome::verified);
    }
    if task.action == Action::Copy && !task.transfer.force_data() {
        match dst.head(&destination_key).await {
            Ok(meta) if meta.size == task.object.size => {
                unchanged(&task.object, &src.head(&key).await?)?;
                let (source_hash, target_hash) =
                    tokio::try_join!(digest(&src, &key), digest(&dst, &destination_key))?;
                unchanged(&task.object, &src.head(&key).await?)?;
                if source_hash == target_hash {
                    crate::cluster::before_publish().await?;
                    crate::comparison::preserve_local_time(task, false)?;
                    return Ok(crate::comparison::Outcome::verified(CopyReceipt {
                        size: source_hash.0,
                        sha256: source_hash.1,
                    }));
                }
            }
            Ok(_) | Err(object_store::Error::NotFound { .. }) => (),
            Err(error) => return Err(error.into()),
        }
    }
    let options = GetOptions {
        if_match: task.object.etag.clone(),
        version: task.object.version.clone(),
        ..Default::default()
    };
    let result = src.get_opts(&key, options).await?;
    unchanged(&task.object, &result.meta)?;
    let default_time = if task.transfer.native_default {
        Some(crate::modtime::read(config, &task.source, &task.object).await?)
    } else {
        None
    };
    let mut input = result.into_stream();
    if task.action == Action::Check {
        let mut hash = Sha256::new();
        let mut size = 0u64;
        while let Some(chunk) = input.try_next().await? {
            size += chunk.len() as u64;
            hash.update(&chunk);
        }
        unchanged(&task.object, &src.head(&key).await?)?;
        let expected = (size, hex::encode(hash.finalize()));
        ensure!(
            expected == digest(&dst, &destination_key).await?,
            "checksum mismatch: {}",
            task.object.key
        );
        return Ok(crate::comparison::Outcome::default());
    }
    // Multipart writes publish only after shutdown; errors abort incomplete uploads.
    // Grow parts for large objects rather than exceeding the S3 multipart part-count limit.
    let part_size = task
        .object
        .size
        .div_ceil(10_000)
        .div_ceil(1024 * 1024)
        .max(8)
        .checked_mul(1024 * 1024)
        .context("part size overflow")?;
    let part_size = usize::try_from(part_size).context("part size exceeds platform capacity")?;
    let mut extensions = object_store::Extensions::new();
    extensions.insert(crate::native::UploadTuning {
        chunk_size: part_size,
    });
    let mut writer = BufWriter::with_capacity(dst.clone(), destination_key.clone(), part_size)
        .with_max_concurrency(2)
        .with_extensions(extensions);
    if let Some(time) = &default_time {
        writer =
            writer.with_attributes(crate::modtime::upload_attributes(config, task, time).await?);
    }
    let result: Result<(u64, String)> = async {
        let mut hash = Sha256::new();
        let mut size = 0u64;
        while let Some(chunk) = input.try_next().await? {
            size += chunk.len() as u64;
            hash.update(&chunk);
            writer.put(chunk).await?;
        }
        ensure!(size == task.object.size, "source length changed");
        unchanged(&task.object, &src.head(&key).await?)?;
        Ok((size, hex::encode(hash.finalize())))
    }
    .await;
    let expected = match result {
        Ok(value) => value,
        Err(e) => {
            let _ = writer.abort().await;
            return Err(e);
        }
    };
    if let Err(error) = crate::cluster::before_publish().await {
        let _ = writer.abort().await;
        return Err(error);
    }
    writer.shutdown().await?;
    ensure!(
        expected == digest(&dst, &destination_key).await?,
        "post-copy checksum mismatch: {}",
        task.object.key
    );
    crate::comparison::preserve_local_time(task, true)?;
    if let Some(time) = &default_time {
        crate::modtime::copied(config, task, time).await?;
    }
    Ok(crate::comparison::Outcome::verified(CopyReceipt {
        size: expected.0,
        sha256: expected.1,
    }))
}

pub async fn run(config: &Config, plan: &Plan, concurrency: usize) -> Result<()> {
    ensure!(
        concurrency > 0 && concurrency <= 256,
        "transfers must be in 1..=256"
    );
    if plan.mode.is_move() {
        return crate::moving::run(config, plan, concurrency).await;
    }
    if plan.mode == Mode::Check && plan.transfer.check.is_some() {
        let errors = stream::iter(&plan.tasks)
            .map(|task| async move {
                execute(config, task)
                    .await
                    .err()
                    .map(|e| format!("{}: {e:#}", task.object.key))
            })
            .buffer_unordered(concurrency)
            .filter_map(|error| async move { error })
            .collect::<Vec<_>>()
            .await;
        ensure!(
            errors.is_empty(),
            "{} check errors:\n{}",
            errors.len(),
            errors.join("\n")
        );
        return Ok(());
    }
    // Delete-after is a separate phase; any failed copy prevents all deletion.
    for deletion in [false, true] {
        stream::iter(
            plan.tasks
                .iter()
                .filter(|t| (t.action == Action::Delete) == deletion),
        )
        .map(|task| async move {
            execute(config, task)
                .await
                .with_context(|| task.object.key.clone())
        })
        .buffer_unordered(concurrency)
        .try_collect::<Vec<_>>()
        .await?;
    }
    Ok(())
}
