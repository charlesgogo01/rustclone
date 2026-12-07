//! Default Equal comparisons produce explicit weak receipts, never SHA copy proofs.
use crate::{
    comparison::{self, Decision, Outcome, Reason, Receipt},
    model::*,
    storage::Config,
};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Times {
    pub source: String,
    pub destination: String,
}
fn delta(times: &Times) -> Result<i128> {
    let ns = |value: &str| -> Result<i128> {
        let t = crate::modtime::parse(value)?;
        Ok(i128::from(t.timestamp()) * 1_000_000_000 + i128::from(t.timestamp_subsec_nanos()))
    };
    Ok(ns(&times.destination)? - ns(&times.source)?)
}
pub(crate) fn validate(proof: &Receipt, task: &Task) -> Result<()> {
    let spec = &task.transfer;
    ensure!(
        spec.native_default
            && !spec.checksum
            && !spec.update
            && !spec.size_only
            && !spec.ignore_existing
            && !spec.ignore_times
            && spec.modify_window.is_none()
            && spec.check.is_none(),
        "default receipt conflicts with explicit comparison options"
    );
    ensure!(
        proof.destination.size == task.object.size && proof.destination.key == task.target_key(),
        "default receipt differs from its planned object"
    );
    let times = proof
        .default_times
        .as_ref()
        .context("default comparison times missing")?;
    let difference = delta(times)?;
    let settings = spec.update_settings()?;
    match proof.reason {
        Reason::DefaultUnsupported => ensure!(
            settings.time_unavailable && proof.hash.is_none(),
            "backend supports modification-time comparisons"
        ),
        Reason::DefaultTime => ensure!(
            !settings.time_unavailable
                && difference.abs() < i128::from(settings.window_ns)
                && proof.hash.is_none(),
            "modification times no longer meet the default window"
        ),
        Reason::DefaultHash => {
            ensure!(
                settings.common_hash && !settings.time_unavailable,
                "no common default hash"
            );
            let hash = proof.hash.as_ref().context("default MD5 proof missing")?;
            ensure!(
                hash.cloud,
                "default MD5 proof requires cloud metadata semantics"
            );
            hash.validate(&Reason::HashMatch)?;
        }
        _ => anyhow::bail!("invalid default comparison reason"),
    }
    Ok(())
}
pub(crate) async fn verify_time(
    config: &Config,
    task: &Task,
    proof: &Receipt,
    source: bool,
) -> Result<()> {
    if let Some(times) = &proof.default_times {
        let (endpoint, object, wanted) = if source {
            (&task.source, &task.object, &times.source)
        } else {
            (&task.destination, &proof.destination, &times.destination)
        };
        ensure!(
            &crate::modtime::read(config, endpoint, object).await? == wanted,
            "logical modification time changed since comparison: {}",
            object.key
        );
    }
    Ok(())
}
async fn hashes(
    config: &Config,
    task: &Task,
    destination: &Snapshot,
) -> Result<Option<crate::stored_hash::Proof>> {
    async fn read(
        config: &Config,
        endpoint: &Endpoint,
        object: &Snapshot,
    ) -> Result<Option<String>> {
        if config.is_bridge(endpoint) {
            let value =
                crate::bridge::hash(config, endpoint, object, crate::listing::Hash::Md5, false)
                    .await?;
            Ok((!value.is_empty()).then_some(value))
        } else {
            crate::stored_hash::read(config, endpoint, object, true).await
        }
    }
    let source = read(config, &task.source, &task.object);
    let target = read(config, &task.destination, destination);
    let (a, b) = tokio::try_join!(source, target)?;
    Ok(match (a, b) {
        (Some(a), Some(b)) if a == b => Some(crate::stored_hash::Proof {
            bridge: config.is_bridge(&task.source) || config.is_bridge(&task.destination),
            cloud: true,
            destination_unchecked: false,
            algorithm: "md5".into(),
            source: Some(a),
            destination: Some(b),
        }),
        _ => None,
    })
}
pub(crate) async fn decide(config: &Config, task: &Task) -> Result<Decision> {
    let bridge = config.is_bridge(&task.source) || config.is_bridge(&task.destination);
    let Some(mut destination) =
        crate::source::stat(config, &task.destination, task.target_key(), bridge).await?
    else {
        return Ok(Decision::Force);
    };
    if destination.size != task.object.size {
        return Ok(Decision::Force);
    }
    let source = crate::source::stat(config, &task.source, &task.object.key, bridge)
        .await?
        .context("comparison source disappeared")?;
    comparison::unchanged(&task.object, &source)?;
    let mut times = Times {
        source: crate::modtime::read(config, &task.source, &task.object).await?,
        destination: crate::modtime::read(config, &task.destination, &destination).await?,
    };
    let settings = task.transfer.update_settings()?;
    let (reason, hash) = if settings.time_unavailable {
        (Reason::DefaultUnsupported, None)
    } else if delta(&times)?.abs() < i128::from(settings.window_ns) {
        (Reason::DefaultTime, None)
    } else {
        if !settings.common_hash
            || !(config.is_bridge(&task.source)
                || crate::stored_hash::eligible(config, &task.source, true))
            || !(config.is_bridge(&task.destination)
                || crate::stored_hash::eligible(config, &task.destination, true))
        {
            return Ok(Decision::Force);
        }
        let proof = match hashes(config, task, &destination).await {
            Ok(Some(proof)) => proof,
            _ => return Ok(Decision::Force),
        };
        if !crate::modtime::set(config, &task.destination, &destination, &times.source).await? {
            return Ok(Decision::Force);
        }
        destination = crate::source::stat(config, &task.destination, task.target_key(), bridge)
            .await?
            .context("time-adjusted destination disappeared")?;
        times.destination = crate::modtime::read(config, &task.destination, &destination).await?;
        (Reason::DefaultHash, Some(proof))
    };
    let current = crate::source::stat(config, &task.source, &task.object.key, bridge)
        .await?
        .context("comparison source disappeared")?;
    comparison::unchanged(&task.object, &current)?;
    destination.key = task.target_key().into();
    let receipt = Receipt {
        reason,
        hash,
        default_times: Some(times),
        destination,
    };
    receipt.validate(task)?;
    if let Some(hash) = &receipt.hash {
        hash.verify(config, &task.source, &task.object, true)
            .await?;
        hash.verify(config, &task.destination, &receipt.destination, false)
            .await?;
    }
    verify_time(config, task, &receipt, true).await?;
    verify_time(config, task, &receipt, false).await?;
    Ok(Decision::Skip(Box::new(Outcome {
        comparison_receipt: Some(receipt),
        skipped: true,
        ..Default::default()
    })))
}
