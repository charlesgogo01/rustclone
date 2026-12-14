use crate::model::{Endpoint, Snapshot};
use anyhow::{Context, Result, bail, ensure};
use futures::TryStreamExt;
use object_store::{
    ObjectMeta, ObjectStore, aws::AmazonS3Builder, local::LocalFileSystem, prefix::PrefixStore,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
};

#[derive(Debug, Clone, Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    #[serde(skip)]
    pub governor: crate::adaptive::Governor,
    #[serde(default, skip_serializing)]
    pub runtime: crate::live::Settings,
    #[serde(skip)]
    pub runtime_file: Option<PathBuf>,
    #[serde(skip)]
    pub invocation_file: Option<PathBuf>,
    #[serde(skip)]
    pub streaming: bool,
    #[serde(skip)]
    pub stream_local_walk: bool,
    #[serde(skip)]
    pub strict_fencing: bool,
    #[serde(skip)]
    pub resume_scans: bool,
    #[serde(skip)]
    pub list_directory: Option<crate::listdir::Spec>,
    #[serde(skip)]
    pub remote_order: Vec<String>,
    #[serde(skip)]
    pub credentials: crate::config_ini::Secrets,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub connection_accounts: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub aliases: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub rclone_s3: BTreeMap<String, Remote>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub rclone_azure: BTreeMap<String, crate::azure::AzureConfig>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub rclone_gcs: BTreeMap<String, crate::gcs::GcsConfig>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub crypts: BTreeMap<String, crate::crypt::CryptConfig>,
    #[serde(skip)]
    pub crypt_keys: Arc<crate::crypt::Keys>,
    #[serde(skip)]
    pub gcs_clients: Arc<crate::gcs::Clients>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub unsupported_remotes: BTreeMap<String, String>,
    /// Per-invocation selection is compiled separately from storage identity.
    #[serde(skip)]
    pub filter: crate::filter::Filter,
    #[serde(skip)]
    pub transfer: crate::comparison::Spec,
    #[serde(skip)]
    pub inventory: Option<crate::inventory::Spec>,
    #[serde(default)]
    pub remotes: BTreeMap<String, Remote>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub services: BTreeMap<String, crate::native::ServiceConfig>,
    #[serde(default)]
    pub bridges: BTreeMap<String, Bridge>,
    pub rclone_config: Option<PathBuf>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Bridge {
    pub path: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Remote {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unsigned: bool,
    pub kind: String,
    pub bucket: String,
    pub region: String,
    pub endpoint: Option<String>,
    pub access_key_env: Option<String>,
    pub secret_key_env: Option<String>,
    pub session_token_env: Option<String>,
    #[serde(default)]
    pub virtual_hosted: bool,
    #[serde(default)]
    pub allow_http: bool,
}

impl Config {
    pub(crate) fn service(&self, name: &str) -> Option<crate::native::ServiceConfig> {
        if let Some(service) = self.services.get(name) {
            return Some(service.clone());
        }
        if let Some((remote, bucket)) = crate::gcs::namespace(name) {
            let mut config = self.rclone_gcs.get(&remote)?.clone();
            config.bucket = bucket;
            return Some(crate::native::ServiceConfig::Gcs(config));
        }
        if let Some((remote, container)) = crate::azure::namespace(name) {
            let mut config = self.rclone_azure.get(&remote)?.clone();
            config.container = container;
            return Some(crate::native::ServiceConfig::AzureBlob(config));
        }
        let name = name.strip_prefix("@sftp-path/")?;
        let name = String::from_utf8(hex::decode(name).ok()?).ok()?;
        let mut service = self.services.get(&name)?.clone();
        let crate::native::ServiceConfig::Sftp {
            endpoint,
            home_relative,
            ..
        } = &mut service
        else {
            return None;
        };
        let mut url = reqwest::Url::parse(endpoint).ok()?;
        url.set_path("/");
        *endpoint = url.into();
        *home_relative = false;
        Some(service)
    }
    pub(crate) async fn physical_endpoint(
        &self,
        ep: &mut Endpoint,
        allow_missing: bool,
    ) -> Result<()> {
        if let Some(name) = &ep.remote
            && let Some((_, mut base)) = crate::crypt::definition(self, name)?
        {
            Box::pin(self.physical_endpoint(&mut base, allow_missing)).await?;
            ep.remote = Some(crate::crypt::physical_name(self, name, &base)?);
            return Ok(());
        }
        if let Some(name) = &ep.remote
            && let Some(service @ crate::native::ServiceConfig::Sftp { .. }) = self.service(name)
        {
            let store = crate::sftp::SftpStore::new(&service, &ep.root, &|name| self.env(name))?;
            let root = store.physical_root(allow_missing).await?;
            let name = if name.starts_with("@sftp-path/") {
                name.clone()
            } else {
                format!("@sftp-path/{}", hex::encode(name))
            };
            ep.remote = Some(name);
            ep.root = root;
        }
        Ok(())
    }
    pub(crate) fn env(&self, name: &str) -> Result<String> {
        self.credentials
            .get(name)
            .map(String::from)
            .or_else(|| std::env::var(name).ok())
            .with_context(|| format!("missing credential reference {name}"))
    }
    pub(crate) fn remote(&self, name: &str) -> Result<Remote> {
        if let Some(remote) = self.remotes.get(name) {
            return Ok(remote.clone());
        }
        let (name, bucket) =
            crate::config_ini::virtual_s3(name).context("unknown native remote")?;
        let mut remote = self
            .rclone_s3
            .get(&name)
            .context("unknown INI S3 remote")?
            .clone();
        remote.bucket = bucket;
        Ok(remote)
    }
    pub fn uses_obs(&self, input: &str) -> Result<bool> {
        let expanded = self.expand_alias(input)?;
        if !crate::source::is_remote(&expanded) {
            return Ok(false);
        }
        let name = expanded.split_once(':').unwrap().0;
        // A submit client may intentionally leave storage definitions to its
        // coordinator. Only resolve configurations known to this process.
        if !self.remotes.contains_key(name)
            && !self.rclone_s3.contains_key(name)
            && !self.crypts.contains_key(name)
        {
            return Ok(false);
        }
        crate::obs::uses(self, &self.endpoint(&expanded, true)?)
    }
    pub fn uses_crypt(&self, input: &str) -> Result<bool> {
        let expanded = self.expand_alias(input)?;
        Ok(expanded
            .split_once(':')
            .is_some_and(|(name, _)| self.crypts.contains_key(name)))
    }
    pub fn expand_alias(&self, input: &str) -> Result<String> {
        let mut input = input.to_string();
        let mut visited = std::collections::BTreeSet::new();
        while let Some((name, root)) = input.split_once(':').filter(|(n, _)| !n.contains('/')) {
            let Some(base) = self.aliases.get(name) else {
                break;
            };
            ensure!(
                visited.insert(name.to_string()) && visited.len() <= 64,
                "alias cycle or nesting limit"
            );
            input = if base.is_empty() {
                if root.is_empty() {
                    ".".into()
                } else {
                    root.to_string()
                }
            } else if root.is_empty() {
                base.clone()
            } else if base.ends_with(':') {
                format!("{base}{root}")
            } else {
                format!("{}/{root}", base.trim_end_matches('/'))
            };
        }
        Ok(input)
    }
    pub fn fingerprint(&self) -> Result<String> {
        let mut names = std::collections::BTreeSet::new();
        for name in self
            .remotes
            .keys()
            .chain(self.services.keys())
            .chain(self.bridges.keys())
            .chain(self.aliases.keys())
            .chain(self.rclone_s3.keys())
            .chain(self.rclone_azure.keys())
            .chain(self.rclone_gcs.keys())
            .chain(self.crypts.keys())
            .chain(self.unsupported_remotes.keys())
        {
            ensure!(
                names.insert(name),
                "remote, alias and bridge names must be unique"
            );
        }
        ensure!(
            self.rclone_s3.values().all(|r| r.bucket.is_empty()),
            "INI S3 templates must not fix a bucket"
        );
        ensure!(
            self.rclone_gcs.values().all(|r| r.bucket.is_empty()),
            "INI GCS templates must not fix a bucket"
        );
        ensure!(
            self.rclone_azure.values().all(|r| r.container.is_empty()),
            "INI Azure templates must not fix a container"
        );
        ensure!(
            self.remotes
                .keys()
                .all(|name| !self.bridges.contains_key(name)),
            "a name cannot identify both a native remote and a bridge"
        );
        ensure!(
            self.services
                .keys()
                .all(|name| !self.remotes.contains_key(name) && !self.bridges.contains_key(name)),
            "native service names must not overlap remotes or bridges"
        );
        let mut hash = Sha256::new();
        hash.update(serde_json::to_vec(self)?);
        for (name, spec) in &self.crypts {
            crate::crypt::definition(self, name)?;
            hash.update(name.as_bytes());
            hash.update(spec.cipher(self)?.fingerprint());
        }
        if !self.bridges.is_empty() {
            let path = self.rclone_config.as_ref().context(
                "bridges require an explicit rclone_config path shared by coordinator and workers",
            )?;
            // OAuth refresh may rewrite upstream configuration during a transfer. Fingerprint
            // the Rust mapping, not mutable upstream credentials; deploy remote definitions
            // consistently across nodes and let rclone manage its own token lifecycle.
            ensure!(
                std::fs::metadata(path)
                    .context("open rclone bridge configuration")?
                    .is_file(),
                "rclone_config must be a file"
            );
        }
        Ok(hex::encode(hash.finalize()))
    }
    pub fn load(path: Option<&Path>) -> Result<Self> {
        let from_env = std::env::var_os("RCLONE_CONFIG").map(PathBuf::from);
        let Some(path) = path.or(from_env.as_deref()) else {
            return Ok(Self::default());
        };
        if path.as_os_str().is_empty() {
            return Ok(Self::default());
        }
        let text = std::fs::read_to_string(path).context("read configuration file")?;
        // A valid native configuration retains its meaning regardless of the
        // filename. INI values are not TOML-quoted and normally fail this parse.
        if let Ok(config) = toml::from_str::<Self>(&text) {
            return Ok(config);
        }
        let native = path.extension().is_some_and(|e| e == "toml")
            || (!text.lines().map(str::trim).any(|s| {
                s.starts_with("type ") || s.starts_with("type=") || s.starts_with("type:")
            }) && text.lines().map(str::trim).any(|s| {
                s.starts_with("[remotes.")
                    || s.starts_with("[services.")
                    || s.starts_with("[crypts.")
                    || s.starts_with("[bridges.")
                    || s.starts_with("rclone_config =")
            }));
        if native {
            toml::from_str(&text).map_err(|e: toml::de::Error| {
                anyhow::anyhow!(
                    "invalid native TOML configuration at byte range {:?}",
                    e.span()
                )
            })
        } else {
            crate::config_ini::load(&text, &std::env::vars().collect())
        }
    }

    pub fn endpoint(&self, input: &str, create: bool) -> Result<Endpoint> {
        let expanded = self.expand_alias(input)?;
        let input = expanded.as_str();
        if let Some((remote, root)) = input.split_once(':')
            && !remote.contains('/')
        {
            if let Some(reason) = self.unsupported_remotes.get(remote) {
                bail!(
                    "remote {remote} is not supported natively: {reason}; use compat for upstream behavior"
                )
            }
            if self.rclone_s3.contains_key(remote) {
                let (bucket, root) = root
                    .trim_matches('/')
                    .split_once('/')
                    .unwrap_or((root.trim_matches('/'), ""));
                ensure!(
                    !bucket.is_empty(),
                    "S3 paths require a bucket: remote:bucket/prefix"
                );
                validate_key(bucket, false)?;
                validate_key(root, true)?;
                return Ok(Endpoint {
                    remote: Some(crate::config_ini::s3_name(remote, bucket)),
                    root: root.into(),
                });
            }
            if self.rclone_gcs.contains_key(remote) {
                let (bucket, root) = root
                    .trim_matches('/')
                    .split_once('/')
                    .unwrap_or((root.trim_matches('/'), ""));
                crate::gcs::bucket(bucket)?;
                validate_key(root, true)?;
                return Ok(Endpoint {
                    remote: Some(crate::gcs::name(remote, bucket)),
                    root: root.into(),
                });
            }
            if let Some(config) = self.rclone_azure.get(remote) {
                let (container, root) = root
                    .trim_matches('/')
                    .split_once('/')
                    .unwrap_or((root.trim_matches('/'), ""));
                crate::azure::validate_container(container)?;
                validate_key(root, true)?;
                ensure!(
                    config
                        .sas_container
                        .as_ref()
                        .is_none_or(|bound| bound == container),
                    "Azure path does not match SAS container restriction"
                );
                return Ok(Endpoint {
                    remote: Some(crate::azure::name(remote, container)),
                    root: root.into(),
                });
            }
            ensure!(
                self.remotes.contains_key(remote)
                    || self.bridges.contains_key(remote)
                    || self.services.contains_key(remote)
                    || self.crypts.contains_key(remote),
                "unknown native remote {remote}; configure it or use `rustclone compat ...`"
            );
            validate_key(root.trim_matches('/'), true)?;
            if root.starts_with('/')
                && matches!(
                    self.services.get(remote),
                    Some(crate::native::ServiceConfig::Sftp { .. })
                )
            {
                return Ok(Endpoint {
                    remote: Some(format!("@sftp-path/{}", hex::encode(remote))),
                    root: root.trim_matches('/').into(),
                });
            }
            return Ok(Endpoint {
                remote: Some(remote.into()),
                root: root.trim_matches('/').into(),
            });
        }
        let path = PathBuf::from(input);
        // lstat("link/") follows the link. Inspect the named directory before
        // canonicalizing it, including paths ending in a slash or "/.".
        reject_link(&path.components().collect::<PathBuf>())?;
        let root = if create {
            canonical_future(&std::path::absolute(&path)?)?
        } else {
            path.canonicalize()
                .with_context(|| format!("open {}", path.display()))?
        };
        if root.exists() {
            ensure!(
                root.is_dir(),
                "native endpoints must be directories; use compat for file-to-file commands"
            );
            if !self.stream_local_walk {
                reject_symlinks(&root)?;
            }
        }
        Ok(Endpoint {
            remote: None,
            root: root.to_str().context("non-UTF8 local root")?.into(),
        })
    }

    /// Normalize explicit endpoints so ordinary native aliases share reservations.
    pub fn identity(&self, ep: &Endpoint) -> Result<String> {
        match &ep.remote {
            None => Ok("local".into()),
            Some(name) => {
                if let Some((_, base)) = crate::crypt::definition(self, name)? {
                    return self.identity(&base);
                }
                if let Some(service) = self.service(name) {
                    return service.identity();
                }
                if let Some(bridge) = self.bridges.get(name) {
                    return Ok(format!("bridge:{}", bridge.path.trim_end_matches('/')));
                }
                let r = self.remote(name)?;
                if let Some(endpoint) = &r.endpoint {
                    let url = reqwest::Url::parse(endpoint)?;
                    if let Some(region) = crate::native::tos_host_region(&url, true) {
                        return Ok(format!("tos|{region}|{}", r.bucket));
                    }
                }
                let endpoint = match &r.endpoint {
                    Some(value) => reqwest::Url::parse(value)?
                        .as_str()
                        .trim_end_matches('/')
                        .to_string(),
                    None if r.kind == "obs" => crate::obs::origin(&r),
                    None => format!("https://s3.{}.amazonaws.com", r.region),
                };
                Ok(format!("{endpoint}|{}", r.bucket))
            }
        }
    }

    pub(crate) fn s3(&self, r: &Remote) -> Result<object_store::aws::AmazonS3> {
        ensure!(
            matches!(r.kind.as_str(), "s3" | "tos" | "obs"),
            "unsupported native kind {}",
            r.kind
        );
        ensure!(
            !r.bucket.is_empty() && !r.bucket.contains('/'),
            "invalid bucket"
        );
        let virtual_hosted = r.virtual_hosted || r.kind == "tos";
        let mut builder = AmazonS3Builder::from_env()
            .with_bucket_name(&r.bucket)
            .with_region(&r.region)
            .with_skip_signature(r.unsigned)
            .with_virtual_hosted_style_request(virtual_hosted)
            .with_allow_http(r.allow_http);
        let endpoint = if r.kind == "obs" {
            Some(crate::obs::origin(r))
        } else {
            r.endpoint.clone()
        };
        if let Some(endpoint) = &endpoint {
            let mut url = reqwest::Url::parse(endpoint)?;
            ensure!(
                url.path() == "/"
                    && url.query().is_none()
                    && url.fragment().is_none()
                    && url.username().is_empty()
                    && url.password().is_none(),
                "endpoint must contain only scheme and host"
            );
            if r.kind == "tos" {
                ensure!(
                    url.scheme() == "https" && !r.allow_http,
                    "TOS requires HTTPS"
                );
                ensure!(
                    url.host_str().unwrap_or_default().starts_with("tos-s3-"),
                    "TOS requires a dedicated S3 endpoint, e.g. https://tos-s3-cn-beijing.volces.com"
                );
            }
            if virtual_hosted {
                let host = format!(
                    "{}.{}",
                    r.bucket,
                    url.host_str().context("missing endpoint host")?
                );
                url.set_host(Some(&host))?;
            }
            builder = builder.with_endpoint(url.as_str().trim_end_matches('/'));
        } else {
            ensure!(r.kind != "tos", "TOS requires endpoint");
        }
        if let Some(env) = &r.access_key_env {
            builder = builder.with_access_key_id(self.env(env)?);
        }
        if let Some(env) = &r.secret_key_env {
            builder = builder.with_secret_access_key(self.env(env)?);
        }
        if let Some(env) = &r.session_token_env {
            builder = builder.with_token(self.env(env)?);
        }
        if r.kind == "obs" {
            builder = builder.with_unsigned_payload(true);
        }
        Ok(builder
            .with_http_connector(crate::cloud_hash::S3Connector(self.governor.clone()))
            .build()?)
    }
    pub fn store(&self, ep: &Endpoint) -> Result<Arc<dyn ObjectStore>> {
        match &ep.remote {
            None => {
                let root = Path::new(&ep.root);
                ensure!(root.is_absolute(), "worker local root must be absolute");
                ensure!(
                    !std::fs::symlink_metadata(root)?.file_type().is_symlink(),
                    "local root is a symlink"
                );
                Ok(Arc::new(
                    LocalFileSystem::new_with_prefix(root)?.with_fsync(true),
                ))
            }
            Some(name) => {
                if let Some((spec, base)) = crate::crypt::definition(self, name)? {
                    return crate::crypt::store(self, spec, &base, &ep.root);
                }

                if let Some(service) = self.service(name) {
                    if let crate::native::ServiceConfig::Gcs(gcs) = &service {
                        return gcs.store(
                            &ep.root,
                            &|name| self.env(name),
                            Some(&self.gcs_clients),
                        );
                    }
                    return service.store_with_env(&ep.root, &|name| self.env(name));
                }
                let r = self.remote(name)?;
                let store: Arc<dyn ObjectStore> = if r.kind == "obs" {
                    crate::obs::wrap(self, &r)?
                } else {
                    Arc::new(self.s3(&r)?)
                };
                validate_key(&ep.root, true)?;
                Ok(Arc::new(PrefixStore::new(
                    store,
                    object_store::path::Path::parse(&ep.root)?,
                )))
            }
        }
    }

    pub fn is_bridge(&self, endpoint: &Endpoint) -> bool {
        endpoint
            .remote
            .as_ref()
            .is_some_and(|name| self.bridges.contains_key(name))
    }

    pub fn endpoints_overlap(&self, a: &Endpoint, b: &Endpoint) -> Result<bool> {
        let roots = |endpoint: &Endpoint| -> Result<Vec<(String, String)>> {
            crate::crypt::scopes(self, endpoint)?
                .into_iter()
                .map(|ep| {
                    if let Some(bridge) = ep.remote.as_ref().and_then(|n| self.bridges.get(n)) {
                        let full = crate::bridge::join(&bridge.path, &ep.root);
                        if crate::source::is_remote(&full) {
                            let (remote, path) =
                                full.split_once(':').context("invalid bridge path")?;
                            let normalized = Path::new(path).components().collect::<PathBuf>();
                            ensure!(
                                !normalized
                                    .components()
                                    .any(|p| p == std::path::Component::ParentDir),
                                "ambiguous bridge base path"
                            );
                            let identity = format!("bridge:{remote}");
                            return Ok((
                                identity,
                                normalized
                                    .to_str()
                                    .context("non-UTF8 bridge root")?
                                    .trim_matches('/')
                                    .to_owned(),
                            ));
                        }
                        let local = canonical_future(&std::path::absolute(full)?)?;
                        return Ok((
                            "local".to_owned(),
                            local.to_str().context("non-UTF8 bridge root")?.to_owned(),
                        ));
                    }
                    let identity = self.identity(&ep)?;
                    let root = match ep.remote.as_ref().and_then(|n| self.service(n)) {
                        Some(service) => service.scope_root(&ep.root)?,
                        None => ep.root,
                    };
                    Ok((identity, root))
                })
                .collect()
        };
        let left = roots(a)?;
        let right = roots(b)?;
        for (id, root) in &left {
            for (other, path) in &right {
                if id == other
                    && (overlaps(root, path)
                        || id == "local" && crate::local_names::overlap(root, path)?)
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}

pub(crate) fn canonical_future(path: &Path) -> Result<PathBuf> {
    if path.exists() {
        return Ok(path.canonicalize()?);
    }
    let name = path.file_name().context("invalid destination path")?;
    let parent = path.parent().context("invalid destination parent")?;
    Ok(canonical_future(parent)?.join(name))
}

pub fn validate_local_key(ep: &Endpoint, key: &str) -> Result<()> {
    if ep.remote.is_some() {
        return Ok(());
    }
    let mut path = PathBuf::from(&ep.root);
    ensure!(path.is_absolute(), "local endpoint must be absolute");
    reject_link(&path)?;
    for part in key.split('/') {
        path.push(part);
        reject_link(&path)?;
    }
    Ok(())
}

fn reject_link(path: &Path) -> Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(meta) => ensure!(
            !meta.file_type().is_symlink(),
            "symlink in object path: {}",
            path.display()
        ),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

pub fn validate_key(key: &str, allow_empty: bool) -> Result<()> {
    ensure!(allow_empty || !key.is_empty(), "empty object key");
    if key.is_empty() {
        return Ok(());
    }
    ensure!(
        !key.contains('\\') && !key.contains('\0'),
        "unsafe object key"
    );
    ensure!(
        key.split('/')
            .all(|s| !s.is_empty() && s != "." && s != ".."),
        "unsafe object key: {key}"
    );
    Ok(())
}

/// Local trees are trusted, stable inputs; reject symlinks instead of following them outside a root.
pub fn reject_symlinks(root: &Path) -> Result<()> {
    for entry in walkdir::WalkDir::new(root).follow_links(false) {
        let entry = entry?;
        if entry.file_type().is_symlink() {
            bail!("symlinks require compat mode: {}", entry.path().display());
        }
    }
    Ok(())
}

pub fn snapshot(meta: ObjectMeta) -> Snapshot {
    Snapshot {
        key: meta.location.to_string(),
        size: meta.size,
        modified: meta.last_modified.to_rfc3339(),
        etag: meta.e_tag,
        version: meta.version,
    }
}

pub async fn list(store: &Arc<dyn ObjectStore>) -> Result<Vec<Snapshot>> {
    list_impl(store, false).await
}

pub async fn list_destination(store: &Arc<dyn ObjectStore>) -> Result<Vec<Snapshot>> {
    list_impl(store, true).await
}

async fn list_impl(store: &Arc<dyn ObjectStore>, allow_missing: bool) -> Result<Vec<Snapshot>> {
    let mut stream = store.list(None);
    let mut out = Vec::new();
    loop {
        let next = match stream.try_next().await {
            Err(object_store::Error::NotFound { .. }) if allow_missing && out.is_empty() => break,
            result => result?,
        };
        let Some(meta) = next else {
            break;
        };
        let item = snapshot(meta);
        validate_key(&item.key, false)?;
        out.push(item);
    }
    out.sort_by(|a, b| a.key.cmp(&b.key));
    Ok(out)
}

pub fn overlaps(a: &str, b: &str) -> bool {
    let a = a.trim_end_matches('/');
    let b = b.trim_end_matches('/');
    a == b
        || a.is_empty()
        || b.is_empty()
        || a.starts_with(&format!("{b}/"))
        || b.starts_with(&format!("{a}/"))
}
