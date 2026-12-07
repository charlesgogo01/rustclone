//! Rust-native protocol adapters. Keys stay raw UTF-8 across the storage seam.
use crate::storage;
use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use futures::{FutureExt, StreamExt, TryStreamExt, stream::BoxStream};
use object_store::{path::Path, *};
use object_store_opendal::OpendalStore;
use opendal::Operator;
use serde::{Deserialize, Serialize};
use std::{fmt, sync::Arc};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "kebab-case", deny_unknown_fields)]
pub enum ServiceConfig {
    AzureBlob(crate::azure::AzureConfig),
    Gcs(crate::gcs::GcsConfig),
    TosNative {
        endpoint: String,
        bucket: String,
        region: String,
        access_key_env: String,
        secret_key_env: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session_token_env: Option<String>,
    },
    Webdav {
        endpoint: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        username_env: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        password_env: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bearer_token_env: Option<String>,
        #[serde(default)]
        allow_http: bool,
    },
    Ftp {
        endpoint: String,
        username_env: String,
        password_env: String,
        #[serde(default)]
        allow_plaintext: bool,
    },
    Sftp {
        endpoint: String,
        username_env: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        password_env: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        private_key_file: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        private_key_env: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        key_passphrase_env: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        known_hosts_file: Option<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        host_keys: Vec<String>,
        #[serde(default)]
        home_relative: bool,
    },
}

pub(crate) fn is_tos_host(url: &reqwest::Url, region: &str, s3: bool) -> bool {
    let prefix = if s3 { "tos-s3-" } else { "tos-" };
    ["volces.com", "ivolces.com"]
        .iter()
        .any(|suffix| url.host_str() == Some(format!("{prefix}{region}.{suffix}").as_str()))
}
pub(crate) fn tos_host_region(url: &reqwest::Url, s3: bool) -> Option<String> {
    let host = url.host_str()?;
    let prefix = if s3 { "tos-s3-" } else { "tos-" };
    for suffix in [".volces.com", ".ivolces.com"] {
        if let Some(region) = host
            .strip_prefix(prefix)
            .and_then(|h| h.strip_suffix(suffix))
            .filter(|r| !r.is_empty())
        {
            return Some(region.into());
        }
    }
    None
}

impl ServiceConfig {
    pub fn validate(&self) -> Result<reqwest::Url> {
        if let Self::AzureBlob(config) = self {
            return config.validate();
        }
        if let Self::Gcs(config) = self {
            return config.validate();
        }
        let endpoint = match self {
            Self::TosNative { endpoint, .. }
            | Self::Webdav { endpoint, .. }
            | Self::Ftp { endpoint, .. }
            | Self::Sftp { endpoint, .. } => endpoint,
            Self::AzureBlob(_) | Self::Gcs(_) => unreachable!(),
        };
        let url = reqwest::Url::parse(endpoint)?;
        ensure!(
            url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none(),
            "endpoint must not contain credentials, query or fragment"
        );
        match self {
            Self::AzureBlob(_) | Self::Gcs(_) => unreachable!(),
            Self::Sftp {
                password_env,
                private_key_file,
                private_key_env,
                known_hosts_file,
                host_keys,
                ..
            } => {
                ensure!(
                    url.scheme() == "sftp" && url.port() != Some(0),
                    "SFTP requires sftp:// and a nonzero port"
                );
                ensure!(
                    private_key_file.is_none() || private_key_env.is_none(),
                    "choose a private key file or environment reference"
                );
                ensure!(
                    password_env.is_some()
                        || private_key_file.is_some()
                        || private_key_env.is_some(),
                    "SFTP requires password or private key authentication"
                );
                ensure!(
                    known_hosts_file.is_some() || !host_keys.is_empty(),
                    "SFTP requires known_hosts_file or pinned host_keys"
                );
                let base = Path::from_url_path(url.path())?;
                storage::validate_key(base.as_ref(), true)?;
            }
            Self::TosNative { bucket, region, .. } => {
                ensure!(
                    url.scheme() == "https" && url.path() == "/" && url.port().is_none(),
                    "TOS native endpoint must be an HTTPS base host"
                );
                ensure!(
                    is_tos_host(&url, region, false),
                    "TOS native endpoint must match region and use tos- (not tos-s3-)"
                );
                ensure!(
                    !bucket.is_empty()
                        && bucket
                            .chars()
                            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-'),
                    "invalid TOS bucket name"
                );
            }
            Self::Webdav {
                allow_http,
                username_env,
                password_env,
                bearer_token_env,
                ..
            } => {
                ensure!(
                    url.scheme() == "https" || (*allow_http && url.scheme() == "http"),
                    "WebDAV requires HTTPS unless allow_http is explicitly enabled"
                );
                ensure!(
                    username_env.is_some() == password_env.is_some(),
                    "WebDAV username and password environment names must be supplied together"
                );
                ensure!(
                    bearer_token_env.is_none() || username_env.is_none(),
                    "choose Basic or Bearer authentication"
                );
                let base = Path::from_url_path(url.path())?;
                storage::validate_key(base.as_ref(), true)?;
            }
            Self::Ftp {
                allow_plaintext, ..
            } => {
                ensure!(
                    url.scheme() == "ftps" || (*allow_plaintext && url.scheme() == "ftp"),
                    "FTP requires explicit TLS (ftps://) unless allow_plaintext is enabled"
                );
                ensure!(url.port() != Some(0), "FTP port must be nonzero");
                let base = Path::from_url_path(url.path())?;
                crate::ftp::validate_path(base.as_ref())?;
            }
        }
        Ok(url)
    }

    pub fn identity(&self) -> Result<String> {
        let url = self.validate()?;
        Ok(match self {
            Self::AzureBlob(config) => config.identity()?,
            Self::Gcs(config) => config.identity()?,
            Self::TosNative { bucket, region, .. } => format!("tos|{region}|{bucket}"),
            Self::Webdav { .. } => format!("webdav|{}", url.origin().ascii_serialization()),
            Self::Ftp { .. } => format!(
                "ftp|{}:{}",
                url.host_str().unwrap(),
                url.port().unwrap_or(21)
            ),
            Self::Sftp { .. } => format!(
                "sftp|{}:{}",
                url.host_str().unwrap(),
                url.port().unwrap_or(22)
            ),
        })
    }
    pub fn scope_root(&self, root: &str) -> Result<String> {
        match self {
            Self::TosNative { .. } | Self::AzureBlob(_) | Self::Gcs(_) => Ok(root.into()),
            Self::Webdav { .. } | Self::Ftp { .. } | Self::Sftp { .. } => {
                let url = self.validate()?;
                let base = Path::from_url_path(url.path())?.to_string();
                Ok([base.as_str(), root]
                    .into_iter()
                    .filter(|s| !s.is_empty())
                    .collect::<Vec<_>>()
                    .join("/"))
            }
        }
    }

    pub fn store(&self, root: &str) -> Result<Arc<dyn ObjectStore>> {
        self.store_with_env(root, &|name| {
            std::env::var(name).with_context(|| format!("missing {name}"))
        })
    }
    pub(crate) fn store_with_env(
        &self,
        root: &str,
        env: &impl Fn(&str) -> Result<String>,
    ) -> Result<Arc<dyn ObjectStore>> {
        if let Self::AzureBlob(config) = self {
            return config.store(root, env);
        }
        if let Self::Gcs(config) = self {
            return config.store(root, env, None);
        }
        if matches!(self, Self::Ftp { .. }) {
            return Ok(Arc::new(crate::ftp::FtpStore::new(self, root, env)?));
        }
        if matches!(self, Self::Sftp { .. }) {
            return Ok(Arc::new(crate::sftp::SftpStore::new(self, root, env)?));
        }
        let operator = self.operator(root, env)?;
        let publisher = match self {
            Self::Webdav { .. } => Some(Arc::new(crate::webdav::Publisher::new(self, root, env)?)),
            _ => None,
        };
        Ok(Arc::new(NativeStore::new(operator, publisher)))
    }

    pub(crate) fn operator(
        &self,
        root: &str,
        env: &impl Fn(&str) -> Result<String>,
    ) -> Result<Operator> {
        self.validate()?;
        storage::validate_key(root, true)?;
        let root = format!("/{}/", root.trim_matches('/'));
        Ok(match self {
            Self::Gcs(_) => anyhow::bail!("GCS uses its dedicated native adapter"),
            Self::AzureBlob(_) => anyhow::bail!("Azure Blob uses the native object_store adapter"),
            Self::Ftp { .. } | Self::Sftp { .. } => {
                anyhow::bail!("SSH/FTP do not use an OpenDAL operator")
            }
            Self::TosNative {
                endpoint,
                bucket,
                region,
                access_key_env,
                secret_key_env,
                session_token_env,
            } => {
                let mut builder = opendal::services::Tos::default()
                    .endpoint(endpoint)
                    .bucket(bucket)
                    .region(region)
                    .root(&root)
                    .access_key_id(&env(access_key_env)?)
                    .secret_access_key(&env(secret_key_env)?);
                if let Some(name) = session_token_env {
                    builder = builder.security_token(&env(name)?);
                }
                Operator::new(builder)?
            }
            Self::Webdav {
                endpoint,
                username_env,
                password_env,
                bearer_token_env,
                ..
            } => {
                let mut builder = opendal::services::Webdav::default()
                    .endpoint(endpoint.trim_end_matches('/'))
                    .root(&root);
                if let (Some(user), Some(password)) = (username_env, password_env) {
                    builder = builder.username(&env(user)?).password(&env(password)?);
                }
                if let Some(token) = bearer_token_env {
                    builder = builder.token(&env(token)?);
                }
                Operator::new(builder)?
            }
        })
    }
}

pub(crate) fn error(error: impl std::error::Error + Send + Sync + 'static) -> object_store::Error {
    object_store::Error::Generic {
        store: "rustclone native",
        source: Box::new(error),
    }
}
pub(crate) fn op_error(err: opendal::Error, path: &str) -> object_store::Error {
    match err.kind() {
        opendal::ErrorKind::NotFound => object_store::Error::NotFound {
            path: path.into(),
            source: Box::new(err),
        },
        opendal::ErrorKind::ConditionNotMatch => object_store::Error::Precondition {
            path: path.into(),
            source: Box::new(err),
        },
        opendal::ErrorKind::AlreadyExists => object_store::Error::AlreadyExists {
            path: path.into(),
            source: Box::new(err),
        },
        opendal::ErrorKind::Unsupported => object_store::Error::NotSupported {
            source: Box::new(err),
        },
        _ => error(err),
    }
}
fn meta(path: &str, m: &opendal::Metadata) -> object_store::Result<ObjectMeta> {
    Ok(ObjectMeta {
        location: Path::parse(path)?,
        size: m.content_length(),
        e_tag: m.etag().map(normalize_etag),
        version: m.version().map(String::from),
        last_modified: m
            .last_modified()
            .and_then(|t| {
                let t = t.into_inner();
                chrono::DateTime::from_timestamp(t.as_second(), t.subsec_nanosecond() as u32)
            })
            .unwrap_or_default(),
    })
}

pub(crate) fn normalize_etag(value: &str) -> String {
    if value.starts_with('"') || value.starts_with("W/") {
        value.into()
    } else {
        format!("\"{value}\"")
    }
}

#[derive(Clone)]
pub(crate) struct NativeStore {
    operator: Operator,
    writes: OpendalStore,
    publisher: Option<Arc<crate::webdav::Publisher>>,
}
impl NativeStore {
    pub(crate) fn new(
        operator: Operator,
        publisher: Option<Arc<crate::webdav::Publisher>>,
    ) -> Self {
        let operator = if publisher.is_none() {
            operator.layer(crate::tos_paths::RawPaths)
        } else {
            operator
        };
        Self {
            writes: OpendalStore::new(operator.clone()),
            operator,
            publisher,
        }
    }
}
impl fmt::Debug for NativeStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NativeStore")
            .field("service", &self.operator.info().scheme())
            .finish_non_exhaustive()
    }
}
impl fmt::Display for NativeStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Rust native {}", self.operator.info().scheme())
    }
}

#[async_trait]
impl ObjectStore for NativeStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        if !opts.tags.is_empty() {
            return Err(object_store::Error::NotSupported {
                source: std::io::Error::other("native object tags are not implemented").into(),
            });
        }
        if let Some(publisher) = &self.publisher {
            return publisher.put(path, payload, opts).await;
        }
        // The external adapter expects escaped keys. The rest of our seam uses raw names.
        self.writes
            .put_opts(
                &Path::from(crate::tos_paths::encode(path.as_ref())),
                payload,
                opts,
            )
            .await
            .map(normalize_put)
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        if !opts.tags.is_empty() {
            return Err(object_store::Error::NotSupported {
                source: std::io::Error::other("native object tags are not implemented").into(),
            });
        }
        if let Some(publisher) = &self.publisher {
            return publisher.multipart(path, opts);
        }
        let chunk = opts
            .extensions
            .get::<UploadTuning>()
            .map_or(8 * 1024 * 1024, |t| t.chunk_size);
        let mut options = opendal::options::WriteOptions {
            chunk: Some(chunk),
            concurrent: 2,
            ..Default::default()
        };
        let mut metadata = std::collections::HashMap::new();
        for (key, value) in opts.attributes.iter() {
            match key {
                Attribute::ContentType => options.content_type = Some(value.to_string()),
                Attribute::CacheControl => options.cache_control = Some(value.to_string()),
                Attribute::ContentDisposition => {
                    options.content_disposition = Some(value.to_string())
                }
                Attribute::ContentEncoding => options.content_encoding = Some(value.to_string()),
                Attribute::Metadata(key) => {
                    metadata.insert(key.to_string(), value.to_string());
                }
                _ => {
                    return Err(object_store::Error::NotSupported {
                        source: std::io::Error::other("unsupported native attribute").into(),
                    });
                }
            }
        }
        if !metadata.is_empty() {
            options.user_metadata = Some(metadata);
        }
        let writer = self
            .operator
            .writer_options(&crate::tos_paths::encode(path.as_ref()), options)
            .await
            .map_err(|e| op_error(e, path.as_ref()))?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        drop(tx);
        Ok(Box::new(TosUpload {
            writer: Arc::new(tokio::sync::Mutex::new(writer)),
            previous: rx,
            path: path.to_string(),
        }))
    }
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
        if let Some(publisher) = &self.publisher {
            return publisher.read_raw(path, opts).await;
        }
        let encoded = crate::tos_paths::encode(path.as_ref());
        let mut stat = self.operator.stat_with(&encoded);
        if let Some(v) = &opts.version {
            stat = stat.version(v);
        }
        let metadata = stat.await.map_err(|e| op_error(e, path.as_ref()))?;
        if metadata.is_dir() {
            return Err(object_store::Error::NotFound {
                path: path.to_string(),
                source: std::io::Error::other("path is a directory").into(),
            });
        }
        let meta = meta(path.as_ref(), &metadata)?;
        opts.check_preconditions(&meta)?;
        let range = opts
            .range
            .as_ref()
            .map(|r| r.as_range(meta.size).map_err(error))
            .transpose()?
            .unwrap_or(0..meta.size);
        let payload = if opts.head || range.is_empty() {
            GetResultPayload::Stream(futures::stream::empty().boxed())
        } else {
            let mut reader = self.operator.reader_with(&encoded);
            if let Some(v) = &opts.version {
                reader = reader.version(v);
            }
            if let Some(etag) = opts.if_match.as_ref().or(meta.e_tag.as_ref()) {
                reader = reader.if_match(etag);
            }
            let reader = reader.await.map_err(|e| op_error(e, path.as_ref()))?;
            let stream = reader
                .into_bytes_stream(range.clone())
                .await
                .map_err(|e| op_error(e, path.as_ref()))?
                .map_err(error)
                .boxed();
            GetResultPayload::Stream(stream)
        };
        let mut attributes = object_store::Attributes::new();
        if let Some(values) = metadata.user_metadata() {
            for (key, value) in values {
                attributes.insert(
                    object_store::Attribute::Metadata(key.to_string().into()),
                    value.to_string().into(),
                );
            }
        }
        Ok(GetResult {
            payload,
            meta,
            range,
            attributes,
            extensions: Default::default(),
        })
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        if let Some(publisher) = &self.publisher {
            let publisher = publisher.clone();
            return locations
                .map(move |result| {
                    let publisher = publisher.clone();
                    async move {
                        let path = result?;
                        publisher.delete_raw(&path).await?;
                        Ok(path)
                    }
                })
                .buffered(8)
                .boxed();
        }
        let op = self.operator.clone();
        locations
            .map(move |result| {
                let op = op.clone();
                async move {
                    let path = result?;
                    op.delete(&crate::tos_paths::encode(path.as_ref()))
                        .await
                        .map_err(|e| op_error(e, path.as_ref()))?;
                    Ok(path)
                }
            })
            .buffered(8)
            .boxed()
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if let Some(publisher) = &self.publisher {
            let publisher = publisher.clone();
            let prefix = prefix.cloned();
            return async move {
                Ok::<_, object_store::Error>(futures::stream::iter(
                    publisher
                        .list_raw(prefix.as_ref(), true)
                        .await?
                        .objects
                        .into_iter()
                        .map(Ok),
                ))
            }
            .into_stream()
            .try_flatten()
            .boxed();
        }
        let op = self.operator.clone();
        let prefix = prefix.map(|p| format!("{p}/")).unwrap_or_default();
        async move {
            let entries = op
                .lister_with(&crate::tos_paths::encode(&prefix))
                .recursive(true)
                .await
                .map_err(|e| op_error(e, &prefix))?;
            Ok::<_, object_store::Error>(
                entries
                    .try_filter(|e| futures::future::ready(e.metadata().is_file()))
                    .map_err(error)
                    .and_then(move |e| {
                        let op = op.clone();
                        async move {
                            let (path, m) = e.into_parts();
                            let m = if m.last_modified().is_none() {
                                op.stat(&crate::tos_paths::encode(&path))
                                    .await
                                    .map_err(|e| op_error(e, &path))?
                            } else {
                                m
                            };
                            meta(&path, &m)
                        }
                    }),
            )
        }
        .into_stream()
        .try_flatten()
        .boxed()
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        if let Some(publisher) = &self.publisher {
            return publisher.list_raw(prefix, false).await;
        }
        let path = prefix.map(|p| format!("{p}/")).unwrap_or_default();
        let mut entries = self
            .operator
            .lister(&crate::tos_paths::encode(&path))
            .await
            .map_err(|e| op_error(e, &path))?;
        let mut result = ListResult {
            common_prefixes: vec![],
            objects: vec![],
            extensions: Default::default(),
        };
        while let Some(entry) = entries.try_next().await.map_err(error)? {
            if entry.metadata().is_dir() {
                result
                    .common_prefixes
                    .push(Path::parse(entry.path().trim_end_matches('/'))?);
            } else {
                let (path, m) = entry.into_parts();
                let m = if m.last_modified().is_none() {
                    self.operator
                        .stat(&crate::tos_paths::encode(&path))
                        .await
                        .map_err(|e| op_error(e, &path))?
                } else {
                    m
                };
                result.objects.push(meta(&path, &m)?);
            }
        }
        Ok(result)
    }
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        opts: CopyOptions,
    ) -> object_store::Result<()> {
        if opts.mode != CopyMode::Overwrite {
            return Err(error(std::io::Error::other(
                "conditional native copy is not implemented",
            )));
        }
        if let Some(publisher) = &self.publisher {
            return publisher.copy_raw(from, to).await;
        }
        self.operator
            .copy(
                &crate::tos_paths::encode(from.as_ref()),
                &crate::tos_paths::encode(to.as_ref()),
            )
            .await
            .map(|_| ())
            .map_err(|e| op_error(e, from.as_ref()))
    }
}

#[derive(Debug, Clone)]
pub(crate) struct UploadTuning {
    pub chunk_size: usize,
}
fn normalize_put(mut result: PutResult) -> PutResult {
    result.e_tag = result.e_tag.as_deref().map(normalize_etag);
    result
}

struct TosUpload {
    writer: Arc<tokio::sync::Mutex<opendal::Writer>>,
    previous: tokio::sync::oneshot::Receiver<()>,
    path: String,
}
impl fmt::Debug for TosUpload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TosUpload")
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}
#[async_trait]
impl MultipartUpload for TosUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let previous = std::mem::replace(&mut self.previous, rx);
        let writer = self.writer.clone();
        let path = self.path.clone();
        async move {
            let _ = previous.await;
            let result = writer
                .lock()
                .await
                .write(opendal::Buffer::from_iter(data))
                .await
                .map_err(|e| op_error(e, &path));
            drop(tx);
            result
        }
        .boxed()
    }
    async fn complete(&mut self) -> object_store::Result<PutResult> {
        let metadata = self
            .writer
            .lock()
            .await
            .close()
            .await
            .map_err(|e| op_error(e, &self.path))?;
        Ok(PutResult {
            e_tag: metadata.etag().map(normalize_etag),
            version: metadata.version().map(String::from),
            extensions: Default::default(),
        })
    }
    async fn abort(&mut self) -> object_store::Result<()> {
        self.writer
            .lock()
            .await
            .abort()
            .await
            .map_err(|e| op_error(e, &self.path))
    }
}
