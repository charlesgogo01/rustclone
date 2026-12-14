//! Receipt-backed moves. Copy success never deletes a source by itself.
use crate::{
    bridge, engine,
    model::*,
    source,
    storage::{self, Config},
};
use anyhow::{Context, Result, ensure};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::{ObjectStoreExt, path::Path};

fn unchanged(expected: &Snapshot, actual: &Snapshot) -> Result<()> {
    ensure!(
        expected.size == actual.size
            && expected.modified == actual.modified
            && expected.etag == actual.etag
            && expected
                .version
                .as_ref()
                .is_none_or(|v| actual.version.as_ref() == Some(v)),
        "move source or destination changed since verification: {}",
        expected.key
    );
    Ok(())
}
async fn digest(
    config: &Config,
    ep: &Endpoint,
    key: &str,
    via_bridge: bool,
) -> Result<CopyReceipt> {
    let (size, sha256) = if via_bridge {
        bridge::digest(config, ep, key).await?
    } else {
        engine::digest(&config.store(ep)?, &Path::parse(key)?).await?
    };
    Ok(CopyReceipt { size, sha256 })
}
fn validate(config: &Config, task: &Task) -> Result<()> {
    ensure!(
        config.fingerprint()? == task.config_digest,
        "worker configuration differs from the job plan"
    );
    storage::validate_key(&task.object.key, false)?;
    storage::validate_key(task.target_key(), false)?;
    storage::validate_local_key(&task.source, &task.object.key)?;
    storage::validate_local_key(&task.destination, task.target_key())?;
    ensure!(
        !config.endpoints_overlap(
            &task.source.scoped(Some(&task.object.key)),
            &task.destination.scoped(Some(task.target_key()))
        )?,
        "move source and destination overlap"
    );
    Ok(())
}

pub async fn execute(
    config: &Config,
    task: &Task,
    receipt: Option<&CopyReceipt>,
) -> Result<Option<CopyReceipt>> {
    execute_outcome(config, task, receipt, None, None)
        .await
        .map(|outcome| outcome.receipt)
}
pub async fn execute_outcome(
    config: &Config,
    task: &Task,
    receipt: Option<&CopyReceipt>,
    compared: Option<&crate::comparison::Receipt>,
    journal: Option<&dyn crate::upload::Journal>,
) -> Result<crate::comparison::Outcome> {
    let mut execution_config = config.clone();
    execution_config.transfer = task.transfer.clone();
    let config = &execution_config;
    match task.action {
        Action::RenameLocal => {
            ensure!(
                config.fingerprint()? == task.config_digest,
                "worker configuration differs from the job plan"
            );
            for (ep, key) in [
                (&task.source, task.object.key.as_str()),
                (&task.destination, task.target_key()),
            ] {
                ensure!(ep.remote.is_none(), "case rename requires local paths");
                storage::validate_key(key, false)?;
                storage::validate_local_key(ep, key)?;
            }
            let current = source::stat(config, &task.source, &task.object.key, false)
                .await?
                .context("case rename source disappeared")?;
            crate::cluster::before_publish().await?;
            crate::local_names::rename(task, &current)?;
            Ok(crate::comparison::Outcome::default())
        }
        Action::MoveCopy => {
            validate(config, task)?;
            ensure!(
                receipt.is_none(),
                "copy phase must not carry a previous receipt"
            );
            let mut copy = task.clone();
            copy.action = Action::Copy;
            ensure!(
                compared.is_none(),
                "copy phase must not carry comparison receipts"
            );
            let outcome = engine::execute_with_journal(config, &copy, journal).await?;
            if let Some(proof) = &outcome.receipt {
                proof.validate(task.object.size)?;
            } else if let Some(proof) = &outcome.comparison_receipt {
                proof.validate(task)?;
            } else {
                ensure!(
                    outcome.skipped && task.transfer.ignore_existing,
                    "move copy returned no completion proof"
                );
            }
            Ok(outcome)
        }
        Action::RemoveSource => {
            validate(config, task)?;
            if let Some(compared) = compared {
                ensure!(
                    receipt.is_none(),
                    "move removal has incompatible receipt types"
                );
                return remove_compared(config, task, compared).await;
            }
            let proof =
                receipt.context("source deletion requires a durable verified-copy receipt")?;
            proof.validate(task.object.size)?;
            let via_bridge = config.is_bridge(&task.source) || config.is_bridge(&task.destination);
            let original = source::stat(config, &task.source, &task.object.key, via_bridge).await?;
            if let Some(actual) = &original {
                unchanged(&task.object, actual)?;
            }
            let destination =
                source::stat(config, &task.destination, task.target_key(), via_bridge)
                    .await?
                    .context("verified move destination disappeared")?;
            ensure!(
                &digest(config, &task.destination, task.target_key(), via_bridge).await? == proof,
                "verified move destination content changed"
            );
            let current = source::stat(config, &task.destination, task.target_key(), via_bridge)
                .await?
                .context("verified move destination disappeared")?;
            unchanged(&destination, &current)?;
            // A reclaimed deletion may follow a successful unlink whose completion
            // report was lost. Its persisted receipt still proves the destination.
            if original.is_none() {
                return Ok(crate::comparison::Outcome::default());
            }
            ensure!(
                &digest(config, &task.source, &task.object.key, via_bridge).await? == proof,
                "move source content differs from copied receipt"
            );
            let current = source::stat(config, &task.source, &task.object.key, via_bridge)
                .await?
                .context("move source disappeared while verifying")?;
            unchanged(&task.object, &current)?;
            // Recheck the target after reading the source, immediately before unlink.
            let current = source::stat(config, &task.destination, task.target_key(), via_bridge)
                .await?
                .context("verified move destination disappeared")?;
            unchanged(&destination, &current)?;
            validate(config, task)?;
            crate::cluster::before_publish().await?;
            if via_bridge {
                bridge::remove_file(config, &task.source, &task.object.key).await?;
            } else {
                config
                    .store(&task.source)?
                    .delete(&Path::parse(&task.object.key)?)
                    .await?;
            }
            ensure!(
                source::stat(config, &task.source, &task.object.key, via_bridge)
                    .await?
                    .is_none(),
                "move source still exists after deletion"
            );
            Ok(crate::comparison::Outcome::default())
        }
        _ => {
            ensure!(
                receipt.is_none(),
                "unexpected copy receipt on ordinary task"
            );
            ensure!(
                compared.is_none(),
                "unexpected comparison receipt on ordinary task"
            );
            let outcome = engine::execute_with_journal(config, task, journal).await?;
            Ok(crate::comparison::Outcome {
                receipt: if task.transfer.file_jobs.is_some() {
                    outcome.receipt
                } else {
                    None
                },
                check_result: outcome.check_result,
                comparison_receipt: if task.transfer.native_default {
                    outcome.comparison_receipt
                } else {
                    None
                },
                skipped: outcome.skipped,
            })
        }
    }
}

pub(crate) async fn run(config: &Config, plan: &Plan, concurrency: usize) -> Result<()> {
    ensure!(
        plan.tasks
            .iter()
            .all(|t| matches!(t.action, Action::MoveCopy | Action::RenameLocal)),
        "move plan contains an unexpected action"
    );
    let verified = stream::iter(plan.tasks.iter())
        .map(|task| async move {
            let proof = execute_outcome(config, task, None, None, None).await?;
            Ok::<_, anyhow::Error>((task, proof))
        })
        .buffer_unordered(concurrency)
        .try_collect::<Vec<_>>()
        .await?;
    // No source removal begins if any object failed its copy/verification phase.
    stream::iter(verified)
        .map(|(task, proof)| async move {
            if proof.receipt.is_none() && proof.comparison_receipt.is_none() {
                return Ok(());
            }
            let mut remove = task.clone();
            remove.action = Action::RemoveSource;
            execute_outcome(
                config,
                &remove,
                proof.receipt.as_ref(),
                proof.comparison_receipt.as_ref(),
                None,
            )
            .await
            .with_context(|| format!("remove move source {}", task.object.key))?;
            Ok::<_, anyhow::Error>(())
        })
        .buffer_unordered(concurrency)
        .try_collect::<Vec<_>>()
        .await?;
    Ok(())
}

async fn remove_compared(
    config: &Config,
    task: &Task,
    proof: &crate::comparison::Receipt,
) -> Result<crate::comparison::Outcome> {
    proof.validate(task)?;
    let bridge = config.is_bridge(&task.source) || config.is_bridge(&task.destination);
    let destination = source::stat(config, &task.destination, task.target_key(), bridge)
        .await?
        .context("compared move destination disappeared")?;
    crate::comparison::unchanged(&proof.destination, &destination)?;
    crate::default_compare::verify_time(config, task, proof, false).await?;
    if let Some(hash) = &proof.hash {
        hash.verify(config, &task.destination, &proof.destination, false)
            .await?;
    }
    if let Some(original) = source::stat(config, &task.source, &task.object.key, bridge).await? {
        crate::comparison::unchanged(&task.object, &original)?;
        crate::default_compare::verify_time(config, task, proof, true).await?;
        if let Some(hash) = &proof.hash {
            hash.verify(config, &task.source, &task.object, true)
                .await?;
        }
        let current = source::stat(config, &task.destination, task.target_key(), bridge)
            .await?
            .context("compared move destination disappeared")?;
        crate::comparison::unchanged(&proof.destination, &current)?;
        crate::default_compare::verify_time(config, task, proof, false).await?;
        if let Some(hash) = &proof.hash {
            hash.verify(config, &task.destination, &proof.destination, false)
                .await?;
        }
        validate(config, task)?;
        crate::cluster::before_publish().await?;
        if bridge {
            crate::bridge::remove_file(config, &task.source, &task.object.key).await?;
        } else {
            config
                .store(&task.source)?
                .delete(&Path::parse(&task.object.key)?)
                .await?;
        }
        ensure!(
            source::stat(config, &task.source, &task.object.key, bridge)
                .await?
                .is_none(),
            "move source still exists after deletion"
        );
    }
    Ok(crate::comparison::Outcome::default())
}
