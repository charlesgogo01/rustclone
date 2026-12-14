//! Only replay non-destructive streaming copies. Continuation tokens are
//! provider-specific, and never treated as lexically ordered object names.
use crate::{
    manifest,
    model::*,
    queue::{Planning, Queue},
    source::Selection,
    storage::Config,
};
use anyhow::{Context, Result, ensure};
use object_store::list::{PaginatedListOptions, PaginatedListStore};
use std::sync::Arc;

pub(crate) fn spec(config: &Config, plan: &Plan) -> Result<Option<String>> {
    if !config.resume_scans
        || !config.streaming
        || plan.mode != Mode::Copy
        || plan.source_key.is_some()
    {
        return Ok(None);
    }
    let bucket = plan.source.remote.as_ref().is_some_and(|n| {
        config.remote(n).is_ok()
            || matches!(
                config.service(n),
                Some(crate::native::ServiceConfig::TosNative { .. })
            )
    });
    if config.list_directory.is_none() && !bucket {
        return Ok(None);
    }
    Ok(Some(serde_json::to_string(&config.list_directory)?))
}

pub(crate) fn restart(
    queue: Arc<Queue>,
    base: &Config,
    scans: &crate::pipeline::Scans,
) -> Result<()> {
    let mut pending = Vec::new();
    for (planning, spec) in queue.unfinished()? {
        let plan = &planning.header;
        ensure!(
            plan.mode == Mode::Copy
                && plan.source_key.is_none()
                && plan.config_digest == base.fingerprint()?,
            "cannot resume {} with different storage configuration",
            planning.job_id()
        );
        let mut config = base.clone();
        config.governor = queue.governor.clone();
        config.streaming = true;
        config.stream_local_walk = true;
        config.filter = crate::filter::Filter::new(plan.filters.clone().unwrap_or_default())?;
        config.transfer = plan.transfer.clone();
        config.list_directory = serde_json::from_str(&spec)?;
        let src = Selection {
            endpoint: plan.source.clone(),
            file: None,
        };
        let dst = Selection {
            endpoint: plan.destination.clone(),
            file: None,
        };
        pending.push((planning, config, src, dst));
    }
    for (planning, config, src, dst) in pending {
        eprintln!("resuming scan {}", planning.job_id());
        scans.register(manifest::launch(planning, config, src, dst, Mode::Copy));
    }
    Ok(())
}
pub(crate) async fn bucket(
    mut planning: Planning,
    config: Config,
    source: Selection,
) -> Result<manifest::Submitted> {
    if let Err(e) = pages(&mut planning, &config, &source.endpoint).await {
        planning.abort_error(&format!("{e:#}")).await?;
        return Err(e);
    }
    planning.finish().await
}

async fn pages(plan: &mut Planning, config: &Config, ep: &Endpoint) -> Result<()> {
    let name = ep.remote.as_deref().context("missing bucket remote")?;
    let prefix = if ep.root.is_empty() {
        String::new()
    } else {
        format!("{}/", ep.root)
    };
    // Only the page in flight during a crash can contain committed batches.
    let mut replay = plan.recovered;
    let mut token = match plan.progress("bucket", None)? {
        Some(s) => match serde_json::from_str::<Option<String>>(&s)? {
            Some(t) => Some(t),
            None => return Ok(()),
        },
        None => None,
    };
    enum Provider {
        Tos(crate::tos_upload::TosMultipart),
        Obs(crate::obs::ObsStore),
        S3(object_store::aws::AmazonS3),
    }
    let provider = if let Some(service @ crate::native::ServiceConfig::TosNative { .. }) =
        config.service(name)
    {
        Provider::Tos(crate::tos_upload::TosMultipart::new(config, &service)?)
    } else {
        let remote = config.remote(name)?;
        if remote.kind == "obs" {
            Provider::Obs(crate::obs::ObsStore::new(config, remote)?)
        } else {
            Provider::S3(config.s3(&remote)?)
        }
    };
    loop {
        let (page, next) = match &provider {
            Provider::Tos(t) => t.list_page(&prefix, token.as_deref()).await?,
            Provider::Obs(o) => o.page(&prefix, token.as_deref(), false).await?,
            Provider::S3(s3) => {
                let result = s3
                    .list_paginated(
                        (!prefix.is_empty()).then_some(prefix.as_str()),
                        PaginatedListOptions {
                            page_token: token.clone(),
                            ..Default::default()
                        },
                    )
                    .await?;
                (result.result, result.page_token)
            }
        };
        ensure!(
            next.is_none() || (next != token && next.as_deref() != Some("")),
            "bucket cursor did not advance"
        );
        let mut batch = Vec::with_capacity(manifest::BATCH);
        for meta in page.objects {
            let mut item = crate::storage::snapshot(meta);
            item.key = item
                .key
                .strip_prefix(&prefix)
                .context("object outside requested prefix")?
                .to_owned();
            if item.key.is_empty() || item.key.ends_with('/') {
                continue;
            }
            crate::storage::validate_key(&item.key, false)?;
            if crate::modtime::selected(config, ep, &item).await? {
                batch.push(item);
                if plan.source_count() == 0 || batch.len() == manifest::BATCH {
                    append_page(
                        plan,
                        replay,
                        std::mem::replace(&mut batch, Vec::with_capacity(manifest::BATCH)),
                    )
                    .await?;
                }
            }
        }
        if !batch.is_empty() {
            append_page(plan, replay, batch).await?;
        }
        plan.progress("bucket", Some(&serde_json::to_string(&next)?))?;
        if next.is_none() {
            return Ok(());
        }
        token = next;
        replay = false;
    }
}

async fn append_page(plan: &mut Planning, replay: bool, batch: Vec<Snapshot>) -> Result<()> {
    if replay {
        plan.append_unique(batch).await
    } else {
        plan.append(true, batch).await
    }
}

#[derive(Default, serde::Serialize, serde::Deserialize)]
pub(crate) struct ReportPosition {
    digest: String,
    pub rows: u64,
    pub selected: u64,
}
impl ReportPosition {
    pub fn load(plan: &Planning, id: &str, digest: &str) -> Result<Self> {
        let pos = if let Some(s) = plan.progress(id, None)? {
            let existing: Self = serde_json::from_str(&s)?;
            ensure!(
                existing.digest == digest,
                "list file or Manifest changed since the checkpoint"
            );
            existing
        } else {
            Self {
                digest: digest.to_owned(),
                ..Default::default()
            }
        };
        pos.save(plan, id)?;
        Ok(pos)
    }
    pub fn save(&self, plan: &Planning, id: &str) -> Result<()> {
        if plan.resumable {
            plan.progress(id, Some(&serde_json::to_string(self)?))?;
        }
        Ok(())
    }
}
