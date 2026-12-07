//! Native encryption remote configuration, key caching and physical reservations.
use crate::{crypt_cipher::Cipher, model::Endpoint, storage::Config};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CryptConfig {
    pub remote: String,
    pub password_env: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub salt_env: Option<String>,
    #[serde(default = "standard")]
    pub filename_encryption: String,
    #[serde(default = "base32")]
    pub filename_encoding: String,
    #[serde(default = "yes")]
    pub directory_name_encryption: bool,
    #[serde(default = "suffix")]
    pub suffix: String,
    #[serde(default)]
    pub no_data_encryption: bool,
    #[serde(default)]
    pub strict_names: bool,
}
fn standard() -> String {
    "standard".into()
}
fn base32() -> String {
    "base32".into()
}
fn yes() -> bool {
    true
}
fn suffix() -> String {
    ".bin".into()
}
#[derive(Default)]
pub struct Keys(Mutex<BTreeMap<String, Arc<Cipher>>>);
impl std::fmt::Debug for Keys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CryptKeys(redacted)")
    }
}
impl CryptConfig {
    pub(crate) fn validate(&self) -> Result<()> {
        ensure!(
            !self.remote.is_empty() && !self.password_env.is_empty(),
            "crypt requires remote and password reference"
        );
        ensure!(
            matches!(
                self.filename_encryption.as_str(),
                "standard" | "off" | "obfuscate"
            ),
            "unsupported crypt filename encryption"
        );
        ensure!(
            matches!(
                self.filename_encoding.as_str(),
                "base32" | "base64" | "base32768"
            ),
            "unsupported crypt filename encoding"
        );
        ensure!(
            (self.suffix.is_empty() || self.suffix.starts_with('.'))
                && !self.suffix.contains('/')
                && !self.suffix.chars().any(char::is_control),
            "invalid crypt suffix"
        );
        Ok(())
    }
    pub(crate) fn cipher(&self, config: &Config) -> Result<Arc<Cipher>> {
        self.validate()?;
        let password = zeroize::Zeroizing::new(config.env(&self.password_env)?);
        let salt = zeroize::Zeroizing::new(
            self.salt_env
                .as_ref()
                .map(|name| config.env(name))
                .transpose()?
                .unwrap_or_default(),
        );
        let mut digest = Sha256::new();
        digest.update(password.len().to_le_bytes());
        digest.update(password.as_bytes());
        digest.update(salt.as_bytes());
        let key = hex::encode(digest.finalize());
        let mut keys = config
            .crypt_keys
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("crypt key cache unavailable"))?;
        if let Some(cipher) = keys.get(&key) {
            return Ok(cipher.clone());
        }
        let cipher = Arc::new(Cipher::new(&password, &salt)?);
        if keys.len() >= 64 {
            keys.clear();
        }
        keys.insert(key, cipher.clone());
        Ok(cipher)
    }
}
pub(crate) fn definition<'a>(
    config: &'a Config,
    name: &str,
) -> Result<Option<(&'a CryptConfig, Endpoint)>> {
    let (name, physical) = if let Some(value) = name.strip_prefix("@crypt/") {
        let mut parts = value.splitn(3, '/');
        let name = String::from_utf8(hex::decode(
            parts.next().context("invalid crypt namespace")?,
        )?)?;
        let binding = parts.next().context("invalid crypt binding")?.to_string();
        let endpoint = serde_json::from_slice::<Endpoint>(&hex::decode(
            parts.next().context("invalid crypt namespace")?,
        )?)?;
        (name, Some((binding, endpoint)))
    } else {
        (name.to_string(), None)
    };
    let Some(spec) = config.crypts.get(&name) else {
        return Ok(None);
    };
    spec.validate()?;
    validate_chain(config, &name)?;
    let base = match physical {
        Some((binding, base)) => {
            ensure!(
                binding == binding_tag(config, spec)?,
                "crypt keys or settings differ from the persisted namespace"
            );
            base
        }
        None => base_endpoint(config, &spec.remote)?,
    };
    Ok(Some((spec, base)))
}
fn base_endpoint(config: &Config, input: &str) -> Result<Endpoint> {
    let expanded = config.expand_alias(input)?;
    if expanded
        .split_once(':')
        .is_some_and(|(name, _)| !name.contains('/'))
    {
        return config.endpoint(&expanded, true);
    }
    let root = crate::storage::canonical_future(&std::path::absolute(&expanded)?)?;
    ensure!(
        !root.exists() || root.is_dir(),
        "crypt underlying local root must be a directory"
    );
    Ok(Endpoint {
        remote: None,
        root: root.to_str().context("non-UTF8 crypt root")?.into(),
    })
}
fn validate_chain(config: &Config, start: &str) -> Result<()> {
    let mut visited = BTreeSet::new();
    let mut name = start.to_string();
    while let Some(spec) = config.crypts.get(&name) {
        ensure!(
            visited.len() < 16 && visited.insert(name.clone()),
            "crypt remote cycle or nesting limit"
        );
        let base = base_endpoint(config, &spec.remote)?;
        let Some(next) = base.remote else {
            break;
        };
        name = next;
    }
    Ok(())
}
fn binding_tag(config: &Config, spec: &CryptConfig) -> Result<String> {
    let mut digest = Sha256::new();
    digest.update(b"rustclone-crypt-namespace-v1");
    digest.update(spec.cipher(config)?.fingerprint());
    digest.update(serde_json::to_vec(spec)?);
    Ok(hex::encode(digest.finalize()))
}
pub(crate) fn physical_name(config: &Config, name: &str, base: &Endpoint) -> Result<String> {
    let name = if let Some(encoded) = name.strip_prefix("@crypt/") {
        String::from_utf8(hex::decode(
            encoded
                .split_once('/')
                .context("invalid crypt namespace")?
                .0,
        )?)?
    } else {
        name.into()
    };
    let encoded = format!(
        "@crypt/{}/{}/{}",
        hex::encode(&name),
        binding_tag(
            config,
            config.crypts.get(&name).context("unknown crypt remote")?
        )?,
        hex::encode(serde_json::to_vec(base)?)
    );
    ensure!(
        encoded.len() <= 65536,
        "crypt physical namespace is too long"
    );
    Ok(encoded)
}
pub(crate) fn scopes(config: &Config, endpoint: &Endpoint) -> Result<Vec<Endpoint>> {
    let mut pending = vec![endpoint.clone()];
    let mut output = Vec::new();
    let mut budget = 0;
    while let Some(ep) = pending.pop() {
        budget += 1;
        ensure!(budget <= 256, "crypt reservation nesting is too complex");
        if let Some((spec, base)) = ep
            .remote
            .as_ref()
            .map(|n| definition(config, n))
            .transpose()?
            .flatten()
        {
            let cipher = spec.cipher(config)?;
            let mut roots = BTreeSet::new();
            for directory in [false, true] {
                roots.insert(cipher.path(&ep.root, directory, false, spec)?);
            }
            for root in roots {
                pending.push(base.scoped((!root.is_empty()).then_some(root.as_str())));
            }
        } else {
            output.push(ep);
        }
    }
    Ok(output)
}
fn storage_root_check(base: &Endpoint, root: &str) -> Result<()> {
    crate::storage::validate_local_key(base, root)
}
pub(crate) fn store(
    config: &Config,
    spec: &CryptConfig,
    base: &Endpoint,
    root: &str,
) -> Result<Arc<dyn object_store::ObjectStore>> {
    ensure!(
        !config.is_bridge(base),
        "native crypt requires a native underlying remote"
    );
    let cipher = spec.cipher(config)?;
    let encrypted_root = cipher.path(root, true, false, spec)?;
    storage_root_check(base, &encrypted_root)?;
    let scoped = base.scoped((!encrypted_root.is_empty()).then_some(encrypted_root.as_str()));
    let base = &scoped;
    let inner = if base.remote.is_none() {
        // The global local store accepts an absent destination root; construction
        // remains read-only so dry-run never creates the encrypted directory.
        crate::storage::validate_local_key(base, "")?;
        Arc::new(object_store::prefix::PrefixStore::new(
            object_store::local::LocalFileSystem::new().with_fsync(true),
            object_store::path::Path::from_absolute_path(&base.root)?,
        )) as Arc<dyn object_store::ObjectStore>
    } else {
        config.store(base)?
    };
    Ok(Arc::new(crate::crypt_store::CryptStore::new(
        inner,
        spec.clone(),
        spec.cipher(config)?,
        base.clone(),
    )))
}

pub fn transform_names(
    config: &Config,
    input: &str,
    decrypt: bool,
    names: &[String],
) -> Result<Vec<String>> {
    let endpoint = config.endpoint(input, true)?;
    let name = endpoint
        .remote
        .as_deref()
        .context("backend encode/decode requires a crypt remote")?;
    let (spec, _) =
        definition(config, name)?.context("backend encode/decode requires a crypt remote")?;
    let cipher = spec.cipher(config)?;
    names
        .iter()
        .map(|name| {
            if name.is_empty() && spec.filename_encryption == "off" {
                ensure!(!decrypt, "not an encrypted filename");
                return Ok(spec.suffix.clone());
            }
            cipher.path(name, false, decrypt, spec)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{StreamExt, TryStreamExt};
    use object_store::{GetOptions, GetRange, ObjectStoreExt, path::Path};
    fn config(base: &std::path::Path, password: &str) -> Result<Config> {
        crate::config_ini::load(
            &format!(
                "[vault]\ntype=crypt\nremote={}\npassword={}\n",
                base.display(),
                crate::config_ini::obscure(password)
            ),
            &BTreeMap::new(),
        )
    }
    #[test]
    fn encryption_keys_bind_fingerprint_and_hidden_credentials() -> Result<()> {
        let root = tempfile::tempdir()?;
        let a = config(root.path(), "")?;
        let same = config(root.path(), "")?;
        assert_eq!(a.fingerprint()?, same.fingerprint()?);
        let mut changed = a.clone();
        changed.crypts.get_mut("vault").unwrap().no_data_encryption = true;
        assert_ne!(a.fingerprint()?, changed.fingerprint()?);
        let rotated = config(root.path(), "encryption-secret-fixture")?;
        assert_ne!(a.fingerprint()?, rotated.fingerprint()?);
        let serialized = serde_json::to_string(&rotated)?;
        let debug = format!("{rotated:?}");
        assert!(!serialized.contains("encryption-secret-fixture"));
        assert!(!debug.contains("encryption-secret-fixture"));
        let env = BTreeMap::from([
            ("RCLONE_CRYPT_FILENAME_ENCRYPTION".into(), "standard".into()),
            (
                "RCLONE_CONFIG_VAULT_FILENAME_ENCRYPTION".into(),
                "off".into(),
            ),
        ]);
        let ini = format!(
            "[vault]\ntype=crypt\nremote={}\npassword={}\n",
            root.path().display(),
            crate::config_ini::obscure("")
        );
        assert_eq!(
            crate::config_ini::load(&ini, &env)?.crypts["vault"].filename_encryption,
            "off"
        );
        Ok(())
    }
    #[tokio::test]
    async fn encrypted_publication_ranges_cancel_and_authentication() -> Result<()> {
        let root = tempfile::tempdir()?;
        let base = root.path().join("absent");
        let config = config(&base, "")?;
        let endpoint = config.endpoint("vault:", true)?;
        let store = config.store(&endpoint)?;
        assert!(
            !base.exists(),
            "store construction must not create destination"
        );
        let key = Path::parse(" dir / raw %2F #; ")?;
        let bytes = (0..(65536 * 3 + 17))
            .map(|i| (i % 251) as u8)
            .collect::<Vec<_>>();
        store.put(&key, bytes.clone().into()).await?;
        let initial = store.head(&key).await?;
        let listed = store.list(None).try_collect::<Vec<_>>().await?;
        assert_eq!(listed[0].size, bytes.len() as u64);
        assert_eq!(listed[0].e_tag, initial.e_tag);
        for range in [
            0..1,
            65530..65545,
            131060..131080,
            (bytes.len() as u64 - 4)..bytes.len() as u64,
        ] {
            let result = store
                .get_opts(
                    &key,
                    GetOptions {
                        range: Some(GetRange::Bounded(range.clone())),
                        ..Default::default()
                    },
                )
                .await?
                .bytes()
                .await?;
            assert_eq!(
                result.as_ref(),
                &bytes[range.start as usize..range.end as usize]
            );
        }
        let mut upload = store.put_multipart(&key).await?;
        let first = upload.put_part("first".into());
        let second = upload.put_part("second".into());
        futures::try_join!(second, first)?;
        assert_eq!(
            store.get(&key).await?.bytes().await?.as_ref(),
            bytes.as_slice()
        );
        upload.complete().await?;
        assert_eq!(
            store.get(&key).await?.bytes().await?.as_ref(),
            b"firstsecond"
        );
        let mut cancelled = store.put_multipart(&key).await?;
        drop(cancelled.put_part("do not publish".into()));
        assert!(cancelled.complete().await.is_err());
        assert_eq!(
            store.get(&key).await?.bytes().await?.as_ref(),
            b"firstsecond"
        );
        let mut abort = store.put_multipart(&key).await?;
        abort.put_part(bytes.clone().into()).await?;
        abort.abort().await?;
        assert_eq!(
            store.get(&key).await?.bytes().await?.as_ref(),
            b"firstsecond"
        );
        store.put(&key, bytes.clone().into()).await?;
        let encoded = config.crypts["vault"].cipher(&config)?.path(
            key.as_ref(),
            false,
            false,
            &config.crypts["vault"],
        )?;
        let path = base.join(encoded);
        let mut ciphertext = std::fs::read(&path)?;
        assert_eq!(&ciphertext[..8], b"RCLONE\0\0");
        assert!(!ciphertext.windows(100).any(|v| v == &bytes[..100]));
        ciphertext[32 + 65552 + 4] ^= 1;
        std::fs::write(path, ciphertext)?;
        assert!(
            store.get(&key).await?.bytes().await.is_err(),
            "tampered block must never decrypt"
        );
        store.delete(&key).await?;
        store.delete(&key).await?;
        assert!(
            store
                .delete_stream(
                    futures::stream::once(async {
                        Err(object_store::Error::Generic {
                            store: "fixture",
                            source: "source listing failed".into(),
                        })
                    })
                    .boxed()
                )
                .try_next()
                .await
                .is_err()
        );
        Ok(())
    }
    #[tokio::test]
    async fn physical_alias_reservations_and_legacy_worker_exclusion() -> Result<()> {
        let root = tempfile::tempdir()?;
        let base = root.path().join("encrypted");
        let config = config(&base, "")?;
        let source = root.path().join("source");
        std::fs::create_dir(&source)?;
        std::fs::write(source.join("file"), "data")?;
        let plan = crate::engine::plan(
            &config,
            source.to_str().unwrap(),
            "vault:data",
            crate::model::Mode::Copy,
        )
        .await?;
        assert!(
            plan.destination
                .remote
                .as_ref()
                .unwrap()
                .starts_with("@crypt/")
        );
        let spec = &config.crypts["vault"];
        let encrypted = spec.cipher(&config)?.path("data", true, false, spec)?;
        let physical = config.endpoint(base.join(encrypted).to_str().unwrap(), true)?;
        assert!(config.endpoints_overlap(&plan.destination_scope(), &physical)?);
        assert!(
            crate::engine::plan(
                &config,
                "vault:data",
                base.to_str().unwrap(),
                crate::model::Mode::Copy
            )
            .await
            .is_err()
        );
        let q = crate::queue::Queue::open(&root.path().join("queue.db"), 1000, 3)?;
        let id = q.submit(&config, &plan)?;
        assert!(q.claim_with(0, true, true)?.is_none());
        let lease = q.claim_features(1, true, true, true)?.unwrap();
        crate::engine::execute(&config, &lease.task).await?;
        assert!(q.finish(lease.task_id, &lease.token, None, 2)?);
        assert_eq!(q.status(&id)?.state, "succeeded");
        let check = crate::engine::plan(
            &config,
            source.to_str().unwrap(),
            "vault:data",
            crate::model::Mode::Check,
        )
        .await?;
        crate::engine::run(&config, &check, 2).await?;
        let cycle = format!(
            "[vault]\ntype=crypt\nremote=vault:loop\npassword={}\n",
            crate::config_ini::obscure("")
        );
        let cycle = crate::config_ini::load(&cycle, &BTreeMap::new())?;
        assert!(cycle.fingerprint().is_err());
        for flag in [
            "pass_bad_blocks=true",
            "filename_encoding=future-codec",
            "show_mapping=true",
        ] {
            let text = format!(
                "[vault]\ntype=crypt\nremote={}\npassword={}\n{flag}\n",
                base.display(),
                crate::config_ini::obscure("")
            );
            let unsupported = crate::config_ini::load(&text, &BTreeMap::new())?;
            assert!(unsupported.endpoint("vault:", true).is_err());
        }
        Ok(())
    }
}
