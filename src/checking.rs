//! Read-only, versioned Rclone check semantics shared by direct and leased tasks.
use crate::{comparison, engine, model::*, source, storage::Config};
use anyhow::{Context, Result, bail, ensure};
use object_store::path::Path;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, clap::Args)]
#[serde(default, deny_unknown_fields)]
pub struct Spec {
    #[arg(skip)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub checkfile: Option<String>,
    /// Versioned structured outcomes; older Workers only return error strings.
    #[arg(skip)]
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub reports: bool,
    #[arg(long, action=clap::ArgAction::Set,num_args=0..=1,require_equals=true,default_missing_value="true",default_value_t=false,overrides_with="download",value_parser=comparison::parse_flag)]
    pub download: bool,
    #[arg(long, action=clap::ArgAction::Set,num_args=0..=1,require_equals=true,default_missing_value="true",default_value_t=false,overrides_with="one_way",value_parser=comparison::parse_flag)]
    pub one_way: bool,
    /// Resolved by the planner; clients cannot choose backend capabilities.
    #[arg(skip)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hash: Option<Hash>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Hash {
    None,
    Md5,
    Bridge,
}
impl Spec {
    pub(crate) async fn resolved(
        &self,
        config: &Config,
        source: &Endpoint,
        destination: &Endpoint,
    ) -> Result<Self> {
        let mut resolved = self.clone();
        if let Some(algorithm) = &self.checkfile {
            ensure!(self.reports, "SUM checks require structured results");
            crate::checksum::supported(config, destination, algorithm, self.download).await?;
        }
        resolved.hash = Some(
            if config.is_bridge(source) || config.is_bridge(destination) {
                Hash::Bridge
            } else if crate::stored_hash::eligible(config, source, true)
                && crate::stored_hash::eligible(config, destination, true)
            {
                Hash::Md5
            } else {
                Hash::None
            },
        );
        Ok(resolved)
    }
}

/// No copy or deletion path is reachable through this executor.
async fn execute_inner(config: &Config, task: &Task) -> Result<()> {
    let spec = task
        .transfer
        .check
        .as_ref()
        .context("missing check semantics")?;
    let hash = spec
        .hash
        .as_ref()
        .context("check hash capability was not resolved")?;
    if spec.checkfile.is_some() {
        return crate::checksum::execute(config, task).await;
    }
    if task.action == Action::CheckExtra {
        ensure!(
            !spec.one_way,
            "one-way check cannot contain destination-only tasks"
        );
        return Err(Finding(
            Category::MissingOnSrc,
            format!("extra destination object: {}", task.object.key),
        )
        .into());
    }
    ensure!(
        task.action == Action::Check,
        "check semantics require check tasks"
    );
    let via_bridge = config.is_bridge(&task.source) || config.is_bridge(&task.destination);
    let actual = source::stat(config, &task.source, &task.object.key, via_bridge)
        .await?
        .context("check source disappeared")?;
    comparison::unchanged(&task.object, &actual)?;
    let mut destination = source::stat(config, &task.destination, task.target_key(), via_bridge)
        .await?
        .ok_or_else(|| Finding(Category::MissingOnDst, "check destination missing".into()))?;
    destination.key = task.target_key().into();
    if actual.size != destination.size {
        return Err(Finding(
            Category::Differ,
            format!("size mismatch: {}", task.object.key),
        )
        .into());
    }
    if !task.transfer.size_only {
        if spec.download {
            let (source_hash, destination_hash) = if via_bridge {
                tokio::try_join!(
                    crate::bridge::digest(config, &task.source, &task.object.key),
                    crate::bridge::digest(config, &task.destination, task.target_key())
                )?
            } else {
                let source = config.store(&task.source)?;
                let target = config.store(&task.destination)?;
                let source_key = Path::parse(&task.object.key)?;
                let target_key = Path::parse(task.target_key())?;
                tokio::try_join!(
                    engine::digest(&source, &source_key),
                    engine::digest(&target, &target_key)
                )?
            };
            if source_hash != destination_hash {
                return Err(Finding(
                    Category::Differ,
                    format!("contents differ: {}", task.object.key),
                )
                .into());
            }
        } else {
            match hash {
                Hash::None => (),
                Hash::Md5 => {
                    ensure!(
                        crate::stored_hash::eligible(config, &task.source, true)
                            && crate::stored_hash::eligible(config, &task.destination, true),
                        "check backend hash capability changed"
                    );
                    compare_md5(config, task, &destination).await?;
                }
                Hash::Bridge => {
                    if !crate::bridge::check(config, task).await? {
                        return Err(Finding(
                            Category::Differ,
                            format!("bridge hashes differ: {}", task.object.key),
                        )
                        .into());
                    }
                }
            }
        }
    }
    // An unchanged size alone is not sufficient when an object was replaced mid-check.
    let current = source::stat(config, &task.source, &task.object.key, via_bridge)
        .await?
        .context("check source disappeared")?;
    comparison::unchanged(&task.object, &current)?;
    let current = source::stat(config, &task.destination, task.target_key(), via_bridge)
        .await?
        .context("check destination disappeared")?;
    comparison::unchanged(&destination, &current)?;
    Ok(())
}

async fn compare_md5(config: &Config, task: &Task, destination: &Snapshot) -> Result<()> {
    let source = crate::stored_hash::read(config, &task.source, &task.object, true);
    let target = crate::stored_hash::read(config, &task.destination, destination, true);
    tokio::pin!(source, target);
    // CheckHashes reads both sides concurrently. An unavailable hash or an error
    // cancels the other read; copying's source-first shortcut is separate.
    let pair = tokio::select! {
        first = &mut source => match first? {
            None => return Ok(()),
            Some(first) => (first, target.await?),
        },
        first = &mut target => match first? {
            None => return Ok(()),
            Some(first) => (first, source.await?),
        },
    };
    if pair.1.is_some_and(|other| other != pair.0) {
        return Err(Finding(Category::Differ, format!("MD5 differ: {}", task.object.key)).into());
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Category {
    Match,
    MissingOnSrc,
    MissingOnDst,
    Differ,
    Error,
}
impl Category {
    pub fn sigil(self) -> char {
        match self {
            Self::Match => '=',
            Self::MissingOnSrc => '-',
            Self::MissingOnDst => '+',
            Self::Differ => '*',
            Self::Error => '!',
        }
    }
}
#[derive(Debug)]
pub(crate) struct Finding(pub(crate) Category, pub(crate) String);
impl std::fmt::Display for Finding {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.write_str(&self.1)
    }
}
impl std::error::Error for Finding {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    pub category: Category,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}
impl Observation {
    pub fn error(error: &anyhow::Error) -> Self {
        Self {
            category: error
                .downcast_ref::<Finding>()
                .map_or(Category::Error, |f| f.0),
            message: Some(format!("{error:#}").chars().take(2048).collect()),
        }
    }
    pub fn ensure_success(&self) -> Result<()> {
        if let Some(message) = &self.message {
            bail!("{message}");
        }
        Ok(())
    }
    pub fn validate(&self, task: &Task, error: Option<&str>) -> Result<()> {
        ensure!(
            task.transfer.check.as_ref().is_some_and(|s| s.reports),
            "check result requires structured check semantics"
        );
        ensure!(
            matches!(
                task.action,
                Action::Check | Action::CheckExtra | Action::SumCheck | Action::SumMissing
            ),
            "check result supplied for a non-check task"
        );
        ensure!(
            task.action != Action::SumCheck
                || !matches!(
                    self.category,
                    Category::MissingOnSrc | Category::MissingOnDst
                ),
            "SUM object check has an invalid result category"
        );
        ensure!(
            task.action != Action::SumMissing || self.category != Category::MissingOnSrc,
            "SUM missing check has an invalid result category"
        );
        ensure!(
            task.action != Action::CheckExtra
                || self.category == Category::MissingOnSrc
                || self.category == Category::Error,
            "extra check has an invalid result category"
        );
        ensure!(
            task.action != Action::Check || self.category != Category::MissingOnSrc,
            "source check cannot be missing on source"
        );
        ensure!(
            self.message.as_deref() == error,
            "check result and task error disagree"
        );
        ensure!(
            match (&self.category, &self.message) {
                (Category::Match, None) => true,
                (Category::Match, Some(_)) | (_, None) => false,
                (_, Some(s)) => !s.is_empty() && s.chars().count() <= 2048,
            },
            "invalid structured check result"
        );
        Ok(())
    }
}
pub(crate) async fn execute(config: &Config, task: &Task) -> Result<comparison::Outcome> {
    let result = execute_inner(config, task).await;
    if task.transfer.check.as_ref().is_some_and(|s| s.reports) {
        let observation = match result {
            Ok(()) => Observation {
                category: Category::Match,
                message: None,
            },
            Err(e) => Observation::error(&e),
        };
        Ok(comparison::Outcome {
            check_result: Some(observation),
            ..Default::default()
        })
    } else {
        result?;
        Ok(comparison::Outcome::default())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Entry {
    pub task_id: i64,
    pub key: String,
    pub result: Observation,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Page {
    pub generation: u64,
    pub entries: Vec<Entry>,
    pub next: Option<i64>,
}
