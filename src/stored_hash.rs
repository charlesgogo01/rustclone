//! Versioned checksum reads for native local and S3/TOS objects. A remote HEAD
//! hash and a size fallback are distinct from a verified SHA-256 copy receipt.
use crate::{comparison::Reason, engine, model::*, storage::Config};
use anyhow::{Result, ensure};
use base64::Engine;
use futures::TryStreamExt;
use md5::{Digest, Md5};
use object_store::{Attribute, GetOptions, ObjectStore, ObjectStoreExt, path::Path};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

pub(crate) fn eligible(config: &Config, endpoint: &Endpoint, cloud: bool) -> bool {
    let Some(name) = &endpoint.remote else {
        return true;
    };
    if config.is_bridge(endpoint)
        || crate::crypt::definition(config, name)
            .ok()
            .flatten()
            .is_some()
    {
        return false;
    }
    match config.service(name) {
        Some(crate::native::ServiceConfig::TosNative { .. }) => true,
        Some(crate::native::ServiceConfig::AzureBlob(_) | crate::native::ServiceConfig::Gcs(_)) => {
            cloud
        }
        Some(_) => false,
        None => config.remote(name).is_ok(),
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Proof {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub bridge: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cloud: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub destination_unchecked: bool,
    pub algorithm: String,
    pub source: Option<String>,
    pub destination: Option<String>,
}
impl Proof {
    pub(crate) fn reason(&self) -> Option<Reason> {
        match (&self.source, &self.destination) {
            (Some(a), Some(b)) if a == b => Some(Reason::HashMatch),
            (None, _) | (_, None) => Some(Reason::HashUnavailable),
            _ => None,
        }
    }
    pub(crate) fn validate(&self, reason: &Reason) -> Result<()> {
        ensure!(
            self.algorithm == "md5",
            "unsupported durable checksum algorithm"
        );
        ensure!(
            !self.destination_unchecked || self.source.is_none() && self.destination.is_none(),
            "invalid unqueried destination hash record"
        );
        for digest in [&self.source, &self.destination].into_iter().flatten() {
            ensure!(
                digest.len() == 32
                    && digest
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
                "invalid durable MD5 digest"
            );
        }
        ensure!(
            self.reason().as_ref() == Some(reason),
            "stored hash proof does not match comparison reason"
        );
        Ok(())
    }
    pub(crate) async fn read(config: &Config, task: &Task, destination: &Snapshot) -> Result<Self> {
        let cloud = task.transfer.cloud_hashes;
        let source = read(config, &task.source, &task.object, cloud).await?;
        // Upstream does not inspect the destination hash if the source has none.
        // Preserve that distinction so a fallback never reads a huge local target.
        let destination_unchecked = source.is_none();
        let target = if destination_unchecked {
            None
        } else {
            read(config, &task.destination, destination, cloud).await?
        };
        Ok(Self {
            bridge: false,
            cloud,
            algorithm: "md5".into(),
            source,
            destination: target,
            destination_unchecked,
        })
    }
    pub(crate) async fn verify(
        &self,
        config: &Config,
        endpoint: &Endpoint,
        object: &Snapshot,
        source: bool,
    ) -> Result<()> {
        ensure!(
            (self.bridge && config.is_bridge(endpoint)) || eligible(config, endpoint, self.cloud),
            "stored-hash backend changed since planning"
        );
        if !source && self.destination_unchecked {
            return Ok(());
        }
        let current = if self.bridge && config.is_bridge(endpoint) {
            let value =
                crate::bridge::hash(config, endpoint, object, crate::listing::Hash::Md5, false)
                    .await?;
            (!value.is_empty()).then_some(value)
        } else {
            read(config, endpoint, object, self.cloud).await?
        };
        ensure!(
            current
                == if source {
                    self.source.clone()
                } else {
                    self.destination.clone()
                },
            "stored checksum availability or value changed since comparison: {}",
            object.key
        );
        Ok(())
    }
}
pub(crate) async fn read(
    config: &Config,
    endpoint: &Endpoint,
    object: &Snapshot,
    cloud: bool,
) -> Result<Option<String>> {
    let store = config.store(endpoint)?;
    if let Some(name) = &endpoint.remote {
        if cloud
            && matches!(
                config.service(name),
                Some(
                    crate::native::ServiceConfig::AzureBlob(_)
                        | crate::native::ServiceConfig::Gcs(_)
                )
            )
        {
            let result = store
                .get_opts(
                    &Path::parse(&object.key)?,
                    GetOptions {
                        head: true,
                        if_match: object.etag.clone(),
                        ..Default::default()
                    },
                )
                .await?;
            engine::unchanged(object, &result.meta)?;
            return crate::cloud_hash::decode(&result.extensions);
        }
        return remote(&store, object).await;
    }
    let key = Path::parse(&object.key)?;
    let result = store
        .get_opts(
            &key,
            GetOptions {
                if_match: object.etag.clone(),
                ..Default::default()
            },
        )
        .await?;
    engine::unchanged(object, &result.meta)?;
    let mut stream = result.into_stream();
    let mut digest = Md5::new();
    let mut size = 0u64;
    while let Some(chunk) = stream.try_next().await? {
        size += chunk.len() as u64;
        digest.update(&chunk);
    }
    ensure!(size == object.size, "source length changed while hashing");
    engine::unchanged(object, &store.head(&key).await?)?;
    Ok(Some(hex::encode(digest.finalize())))
}
pub(crate) async fn remote(
    store: &Arc<dyn ObjectStore>,
    object: &Snapshot,
) -> Result<Option<String>> {
    let result = store
        .get_opts(
            &Path::parse(&object.key)?,
            GetOptions {
                head: true,
                if_match: object.etag.clone(),
                ..Default::default()
            },
        )
        .await?;
    engine::unchanged(object, &result.meta)?;
    let mut digest = result
        .meta
        .e_tag
        .as_ref()
        .map(|s| s.to_ascii_lowercase().trim_matches('"').to_owned())
        .filter(|s| s.len() == 32 && hex::decode(s).is_ok());
    if let Some(value) = result
        .attributes
        .get(&Attribute::Metadata("md5chksum".into()))
        && let Ok(bytes) = base64::engine::general_purpose::STANDARD.decode(value.as_ref())
        && bytes.len() == 16
    {
        digest = Some(hex::encode(bytes));
    }
    Ok(digest)
}
