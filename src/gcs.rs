//! Google Cloud Storage JSON API, explicit authentication, and generation-safe publication.
use crate::{
    config_ini::Secrets,
    native::{self, NativeStore},
    storage,
};
use anyhow::{Context, Result, bail, ensure};
use async_trait::async_trait;
use futures::{FutureExt, StreamExt, stream::BoxStream};
use object_store::{path::Path, *};
use opendal::Operator;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fmt,
    sync::{Arc, Mutex},
};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GcsConfig {
    #[serde(default)]
    pub bucket: String,
    #[serde(default)]
    pub endpoint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_account_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_account_file: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bearer_token_env: Option<String>,
    #[serde(default)]
    pub anonymous: bool,
    #[serde(default)]
    pub allow_http: bool,
    #[serde(default = "default_acl")]
    pub object_acl: String,
    #[serde(default)]
    pub bucket_policy_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_class: Option<String>,
}
fn default_acl() -> String {
    "private".into()
}
#[derive(Default)]
pub struct Clients(Mutex<BTreeMap<String, Arc<dyn ObjectStore>>>);
impl fmt::Debug for Clients {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GcsClients(redacted)")
    }
}
impl GcsConfig {
    pub(crate) fn validate(&self) -> Result<reqwest::Url> {
        if !self.bucket.is_empty() {
            bucket(&self.bucket)?;
        }
        ensure!(
            usize::from(self.service_account_env.is_some())
                + usize::from(self.service_account_file.is_some())
                + usize::from(self.bearer_token_env.is_some())
                + usize::from(self.anonymous)
                == 1,
            "choose exactly one GCS service account, static bearer token or anonymous mode"
        );
        ensure!(
            matches!(
                self.object_acl.as_str(),
                "authenticatedRead"
                    | "bucketOwnerFullControl"
                    | "bucketOwnerRead"
                    | "private"
                    | "projectPrivate"
                    | "publicRead"
            ),
            "unsupported GCS object ACL"
        );
        if let Some(class) = &self.storage_class {
            ensure!(
                matches!(
                    class.as_str(),
                    "STANDARD"
                        | "NEARLINE"
                        | "COLDLINE"
                        | "ARCHIVE"
                        | "MULTI_REGIONAL"
                        | "REGIONAL"
                        | "DURABLE_REDUCED_AVAILABILITY"
                ),
                "unsupported GCS storage class"
            );
        }
        let url = reqwest::Url::parse(if self.endpoint.is_empty() {
            "https://storage.googleapis.com"
        } else {
            &self.endpoint
        })
        .map_err(|_| anyhow::anyhow!("invalid GCS endpoint"))?;
        ensure!(
            url.host_str().is_some()
                && url.port() != Some(0)
                && url.path() == "/"
                && url.query().is_none()
                && url.fragment().is_none()
                && url.username().is_empty()
                && url.password().is_none(),
            "GCS endpoint must be a service origin without credentials or resource paths"
        );
        ensure!(
            url.scheme() == "https" || self.allow_http && url.scheme() == "http",
            "GCS requires HTTPS unless allow_http is enabled"
        );
        Ok(url)
    }
    pub(crate) fn identity(&self) -> Result<String> {
        let url = self.validate()?;
        let standard = url.scheme() == "https"
            && url.port().is_none()
            && matches!(
                url.host_str(),
                Some(
                    "storage.googleapis.com" | "www.googleapis.com" | "storage.mtls.googleapis.com"
                )
            );
        Ok(format!(
            "gcs|{}|{}",
            if standard {
                "googleapis.com"
            } else {
                url.as_str().trim_end_matches('/')
            },
            self.bucket
        ))
    }
    fn credential(&self, env: &impl Fn(&str) -> Result<String>) -> Result<Option<String>> {
        let json = if let Some(name) = &self.service_account_env {
            Some(env(name)?)
        } else if let Some(path) = &self.service_account_file {
            ensure!(
                std::fs::metadata(path)
                    .map_err(|_| anyhow::anyhow!("cannot read GCS service account file"))?
                    .len()
                    <= 1024 * 1024,
                "GCS service account file is too large"
            );
            Some(
                std::fs::read_to_string(path)
                    .map_err(|_| anyhow::anyhow!("cannot read GCS service account file"))?,
            )
        } else {
            None
        };
        if let Some(json) = &json {
            ensure!(
                json.len() <= 1024 * 1024,
                "GCS service account JSON is too large"
            );
            let value: serde_json::Value = serde_json::from_str(json)
                .map_err(|_| anyhow::anyhow!("invalid GCS service account JSON"))?;
            ensure!(
                value.get("type").and_then(|v| v.as_str()) == Some("service_account"),
                "GCS requires service_account JSON"
            );
            for key in ["client_email", "private_key"] {
                ensure!(
                    value
                        .get(key)
                        .and_then(|v| v.as_str())
                        .is_some_and(|s| !s.is_empty()),
                    "incomplete GCS service account JSON"
                );
            }
            if let Some(uri) = value.get("token_uri").and_then(|v| v.as_str()) {
                let url = reqwest::Url::parse(uri)
                    .map_err(|_| anyhow::anyhow!("invalid GCS token endpoint"))?;
                ensure!(
                    url.host_str().is_some()
                        && url.username().is_empty()
                        && url.password().is_none()
                        && url.query().is_none()
                        && url.fragment().is_none()
                        && (url.scheme() == "https"
                            || self.allow_http
                                && url.scheme() == "http"
                                && matches!(
                                    url.host_str(),
                                    Some("127.0.0.1" | "localhost" | "[::1]")
                                )),
                    "GCS token endpoint requires HTTPS except explicit loopback development"
                );
            }
        }
        Ok(json)
    }
    fn connect(
        &self,
        env: &impl Fn(&str) -> Result<String>,
        json: Option<&str>,
    ) -> Result<Arc<dyn ObjectStore>> {
        self.validate()?;
        ensure!(!self.bucket.is_empty(), "GCS paths require a bucket");
        let endpoint = self.validate()?;
        let mut builder = opendal::services::Gcs::default()
            .endpoint(endpoint.as_str().trim_end_matches('/'))
            .bucket(&self.bucket)
            .root("/")
            .disable_config_load()
            .disable_vm_metadata();
        if !self.bucket_policy_only {
            builder = builder.predefined_acl(&self.object_acl);
        }
        if let Some(class) = &self.storage_class {
            builder = builder.default_storage_class(class);
        }
        if self.anonymous {
            builder = builder.skip_signature();
        }
        let provider =
            || -> Result<reqsign_core::ProvideCredentialChain<reqsign_google::Credential>> {
                let mut chain = reqsign_core::ProvideCredentialChain::new();
                if let Some(json) = json {
                    let data: serde_json::Value = serde_json::from_str(json)
                        .map_err(|_| anyhow::anyhow!("invalid GCS service account JSON"))?;
                    chain = chain.push(
                        reqsign_google::ServiceAccountTokenCredentialProvider::from_provider(
                            reqsign_google::StaticCredentialProvider::new(json),
                        )
                        .with_scope("https://www.googleapis.com/auth/devstorage.read_write")
                        .with_token_uri(
                            data.get("token_uri")
                                .and_then(|v| v.as_str())
                                .unwrap_or("https://oauth2.googleapis.com/token"),
                        )
                        .map_err(|_| anyhow::anyhow!("invalid GCS OAuth endpoint"))?,
                    );
                }
                if let Some(name) = &self.bearer_token_env {
                    let token = env(name)?;
                    ensure!(!token.is_empty(), "empty GCS bearer token");
                    chain = chain.push(reqsign_google::TokenCredentialProvider::new(token));
                }
                Ok(chain)
            };
        let signer = if self.anonymous {
            None
        } else {
            builder = builder.credential_provider_chain(provider()?);
            Some(reqsign_core::Signer::new(
                reqsign_core::Context::new().with_http_send(opendal::HttpTransporter::default()),
                provider()?,
                reqsign_google::RequestSigner::new("storage")
                    .with_scope("https://www.googleapis.com/auth/devstorage.read_write"),
            ))
        };
        let operator = Operator::new(builder)
            .map_err(|_| anyhow::anyhow!("invalid GCS connection or credentials"))?;
        Ok(Arc::new(GcsStore {
            inner: NativeStore::new(operator.clone(), None),
            operator: operator.layer(crate::tos_paths::RawPaths),
            endpoint,
            bucket: self.bucket.clone(),
            signer,
            client: reqwest::Client::builder()
                .no_gzip()
                .no_brotli()
                .no_deflate()
                .no_zstd()
                .connect_timeout(std::time::Duration::from_secs(30))
                .timeout(std::time::Duration::from_secs(300))
                .build()
                .context("create GCS HTTP client")?,
        }))
    }
    pub(crate) fn store(
        &self,
        root: &str,
        env: &impl Fn(&str) -> Result<String>,
        clients: Option<&Clients>,
    ) -> Result<Arc<dyn ObjectStore>> {
        self.validate()?;
        storage::validate_key(root, true)?;
        let json = self.credential(env)?;
        let store = if let Some(clients) = clients {
            let mut digest = Sha256::new();
            digest.update(serde_json::to_vec(self)?);
            if let Some(json) = &json {
                digest.update(json);
            }
            if let Some(name) = &self.bearer_token_env {
                digest.update(env(name)?);
            }
            let key = hex::encode(digest.finalize());
            let mut entries = clients
                .0
                .lock()
                .map_err(|_| anyhow::anyhow!("GCS client cache unavailable"))?;
            if let Some(store) = entries.get(&key) {
                store.clone()
            } else {
                let store = self.connect(env, json.as_deref())?;
                if entries.len() >= 128 {
                    entries.clear();
                }
                entries.insert(key, store.clone());
                store
            }
        } else {
            self.connect(env, json.as_deref())?
        };
        Ok(Arc::new(object_store::prefix::PrefixStore::new(
            store,
            Path::parse(root)?,
        )))
    }
}
pub(crate) fn bucket(value: &str) -> Result<()> {
    ensure!(
        (3..=222).contains(&value.len())
            && value
                .bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || b"._-".contains(&c))
            && value.as_bytes()[0].is_ascii_alphanumeric()
            && value.as_bytes()[value.len() - 1].is_ascii_alphanumeric(),
        "invalid GCS bucket name"
    );
    Ok(())
}
pub(crate) fn name(remote: &str, bucket: &str) -> String {
    format!("@ini-gcs/{}/{}", hex::encode(remote), hex::encode(bucket))
}
pub(crate) fn namespace(value: &str) -> Option<(String, String)> {
    let (remote, name) = value.strip_prefix("@ini-gcs/")?.split_once('/')?;
    let remote = String::from_utf8(hex::decode(remote).ok()?).ok()?;
    let name = String::from_utf8(hex::decode(name).ok()?).ok()?;
    bucket(&name).ok()?;
    Some((remote, name))
}

fn expand_file(value: &str) -> Result<String> {
    let value = if let Some(rest) = value.strip_prefix("~/") {
        format!(
            "{}/{}",
            std::env::var("HOME").context("service account home directory is unavailable")?,
            rest
        )
    } else {
        value.into()
    };
    let pattern = regex::Regex::new(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}|\$([A-Za-z_][A-Za-z0-9_]*)")?;
    let mut out = String::new();
    let mut position = 0;
    for captures in pattern.captures_iter(&value) {
        let matched = captures.get(0).unwrap();
        out.push_str(&value[position..matched.start()]);
        let name = captures
            .get(1)
            .or_else(|| captures.get(2))
            .unwrap()
            .as_str();
        out.push_str(
            &std::env::var(name)
                .map_err(|_| anyhow::anyhow!("service account path variable is unavailable"))?,
        );
        position = matched.end();
    }
    out.push_str(&value[position..]);
    Ok(out)
}
pub(crate) fn from_ini(
    remote: &str,
    values: &BTreeMap<String, String>,
    secrets: &mut Secrets,
) -> Result<GcsConfig> {
    let value = |key: &str| values.get(key).map(String::as_str).unwrap_or("");
    let boolean = |key: &str| -> Result<bool> {
        match value(key).to_ascii_lowercase().as_str() {
            "" | "false" | "0" | "f" => Ok(false),
            "true" | "1" | "t" => Ok(true),
            _ => bail!("invalid GCS boolean option"),
        }
    };
    ensure!(
        !boolean("directory_markers")?,
        "GCS identity chains and directory markers are not supported natively"
    );
    ensure!(
        matches!(value("encoding"), "" | "None" | "Raw"),
        "unsupported GCS filename encoding"
    );
    let mut endpoint = value("endpoint").to_string();
    if !endpoint.is_empty() {
        let mut url = reqwest::Url::parse(&endpoint)
            .map_err(|_| anyhow::anyhow!("invalid GCS INI endpoint"))?;
        ensure!(
            matches!(url.path(), "/" | "/storage/v1" | "/storage/v1/"),
            "unsupported GCS endpoint subpath"
        );
        url.set_path("/");
        endpoint = url.into();
    }
    let mut config = GcsConfig {
        bucket: String::new(),
        allow_http: endpoint.starts_with("http://"),
        endpoint,
        service_account_env: None,
        service_account_file: None,
        bearer_token_env: None,
        anonymous: false,
        object_acl: if value("object_acl").is_empty() {
            default_acl()
        } else {
            value("object_acl").into()
        },
        bucket_policy_only: boolean("bucket_policy_only")?,
        storage_class: (!value("storage_class").is_empty()).then(|| value("storage_class").into()),
    };
    // Upstream loads a file only if inline credentials are absent, then
    // anonymous mode precedes service-account, env_auth and access_token modes.
    let file = if value("service_account_credentials").is_empty()
        && !value("service_account_file").is_empty()
    {
        Some(expand_file(value("service_account_file"))?)
    } else {
        None
    };
    if boolean("anonymous")? {
        if let Some(path) = file {
            std::fs::read(path)
                .map_err(|_| anyhow::anyhow!("cannot read GCS service account file"))?;
        }
        config.anonymous = true;
    } else if !value("service_account_credentials").is_empty() {
        config.service_account_env = Some(secrets.insert(
            remote,
            "gcs_service_account",
            value("service_account_credentials").into(),
        ));
    } else if let Some(file) = file {
        config.service_account_file = Some(file);
    } else if boolean("env_auth")? {
        bail!("native GCS environment identity chains are unsupported");
    } else if !value("access_token").is_empty() {
        config.bearer_token_env =
            Some(secrets.insert(remote, "gcs_bearer", value("access_token").into()));
    } else {
        bail!(
            "native GCS requires an explicit service account, static access token or anonymous mode"
        );
    }
    config.validate()?;
    Ok(config)
}

fn safe(error: Error) -> Error {
    let source = || {
        Box::<dyn std::error::Error + Send + Sync>::from(std::io::Error::other(
            "GCS request failed (credential and session details redacted)",
        ))
    };
    match error {
        Error::NotFound { path, .. } => Error::NotFound {
            path,
            source: source(),
        },
        Error::AlreadyExists { path, .. } => Error::AlreadyExists {
            path,
            source: source(),
        },
        Error::Precondition { path, .. } => Error::Precondition {
            path,
            source: source(),
        },
        Error::NotModified { path, .. } => Error::NotModified {
            path,
            source: source(),
        },
        Error::PermissionDenied { path, .. } => Error::PermissionDenied {
            path,
            source: source(),
        },
        Error::Unauthenticated { path, .. } => Error::Unauthenticated {
            path,
            source: source(),
        },
        Error::NotSupported { .. } => Error::NotSupported { source: source() },
        _ => Error::Generic {
            store: "gcs",
            source: source(),
        },
    }
}
#[derive(Clone)]
struct GcsStore {
    inner: NativeStore,
    operator: Operator,
    endpoint: reqwest::Url,
    bucket: String,
    signer: Option<reqsign_core::Signer<reqsign_google::Credential>>,
    client: reqwest::Client,
}
impl fmt::Debug for GcsStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GcsStore(credentials redacted)")
    }
}
impl fmt::Display for GcsStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Rust native GCS")
    }
}
fn options(attributes: &Attributes) -> object_store::Result<opendal::options::WriteOptions> {
    let mut options = opendal::options::WriteOptions {
        chunk: Some(8 * 1024 * 1024),
        concurrent: 1,
        ..Default::default()
    };
    let mut metadata = std::collections::HashMap::new();
    for (key, value) in attributes.iter() {
        match key {
            Attribute::ContentType => options.content_type = Some(value.to_string()),
            Attribute::CacheControl => options.cache_control = Some(value.to_string()),
            Attribute::ContentDisposition => options.content_disposition = Some(value.to_string()),
            Attribute::ContentEncoding => options.content_encoding = Some(value.to_string()),
            Attribute::Metadata(key) => {
                metadata.insert(key.to_string(), value.to_string());
            }
            _ => {
                return Err(Error::NotSupported {
                    source: "unsupported GCS attribute".into(),
                });
            }
        }
    }
    if !metadata.is_empty() {
        options.user_metadata = Some(metadata);
    }
    Ok(options)
}
impl GcsStore {
    async fn request(
        &self,
        path: &Path,
        version: Option<&str>,
        media: bool,
        range: Option<std::ops::Range<u64>>,
    ) -> object_store::Result<reqwest::Response> {
        let mut url = self.endpoint.clone();
        url.path_segments_mut()
            .map_err(|_| native::error(std::io::Error::other("invalid GCS origin")))?
            .clear()
            .extend(["storage", "v1", "b", &self.bucket, "o", path.as_ref()]);
        if let Some(version) = version {
            url.query_pairs_mut().append_pair("generation", version);
        }
        if media {
            url.query_pairs_mut().append_pair("alt", "media");
        }
        let request = http::Request::builder()
            .method("GET")
            .uri(url.as_str())
            .header(
                http::header::ACCEPT_ENCODING,
                if media { "gzip" } else { "identity" },
            )
            .body(())
            .map_err(native::error)?;
        let (mut parts, _) = request.into_parts();
        if let Some(signer) = &self.signer {
            signer
                .sign(&mut parts, None)
                .await
                .map_err(|e| safe(native::error(e)))?;
        }
        parts.headers.remove(http::header::HOST);
        if let Some(range) = range {
            parts.headers.insert(
                http::header::RANGE,
                format!("bytes={}-{}", range.start, range.end - 1)
                    .parse()
                    .map_err(native::error)?,
            );
        }
        let response = self
            .client
            .get(parts.uri.to_string())
            .headers(parts.headers)
            .send()
            .await
            .map_err(|e| safe(native::error(e)))?;
        if !response.status().is_success() {
            let source = || {
                Box::<dyn std::error::Error + Send + Sync>::from(std::io::Error::other(
                    "GCS request failed (response details redacted)",
                ))
            };
            let path = path.to_string();
            return Err(match response.status().as_u16() {
                404 => Error::NotFound {
                    path,
                    source: source(),
                },
                412 => Error::Precondition {
                    path,
                    source: source(),
                },
                304 => Error::NotModified {
                    path,
                    source: source(),
                },
                401 => Error::Unauthenticated {
                    path,
                    source: source(),
                },
                403 => Error::PermissionDenied {
                    path,
                    source: source(),
                },
                _ => Error::Generic {
                    store: "gcs",
                    source: source(),
                },
            });
        }
        Ok(response)
    }
    async fn upload(
        &self,
        path: &Path,
        mode: PutMode,
        attributes: Attributes,
    ) -> object_store::Result<Upload> {
        let mut options = options(&attributes)?;
        match mode {
            PutMode::Create => options.if_not_exists = true,
            PutMode::Update(version) => {
                let generation = if let Some(etag) = version.e_tag {
                    let current = self.head(path).await?;
                    if current.e_tag.as_deref() != Some(native::normalize_etag(&etag).as_str())
                        || version
                            .version
                            .as_ref()
                            .is_some_and(|v| current.version.as_ref() != Some(v))
                    {
                        return Err(Error::Precondition {
                            path: path.to_string(),
                            source: "GCS conditional update snapshot changed".into(),
                        });
                    }
                    current.version
                } else {
                    version.version
                };
                options.if_version_match = Some(generation.ok_or_else(|| Error::NotSupported {
                    source: "GCS conditional update requires a generation or ETag".into(),
                })?);
            }
            PutMode::Overwrite => match self.head(path).await {
                Ok(meta) => {
                    options.if_version_match =
                        Some(meta.version.ok_or_else(|| Error::NotSupported {
                            source: "GCS metadata lacks generation".into(),
                        })?)
                }
                Err(Error::NotFound { .. }) => options.if_not_exists = true,
                Err(error) => return Err(error),
            },
        }
        let temp = tempfile::NamedTempFile::new().map_err(native::error)?;
        let file = tokio::fs::File::from_std(temp.reopen().map_err(native::error)?);
        Ok(Upload {
            operator: self.operator.clone(),
            path: path.clone(),
            options,
            temp: Some(temp),
            file: Arc::new(tokio::sync::Mutex::new(file)),
            length: 0,
            finished: false,
        })
    }
}
#[async_trait]
impl ObjectStore for GcsStore {
    async fn put_opts(
        &self,
        path: &Path,
        data: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        if !opts.tags.is_empty() {
            return Err(Error::NotSupported {
                source: "GCS tags unsupported".into(),
            });
        }
        let mut upload = self.upload(path, opts.mode, opts.attributes).await?;
        upload.put_part(data).await?;
        upload.complete().await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        if !opts.tags.is_empty() {
            return Err(Error::NotSupported {
                source: "GCS tags unsupported".into(),
            });
        }
        Ok(Box::new(
            self.upload(path, PutMode::Overwrite, opts.attributes)
                .await?,
        ))
    }
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
        let response = self
            .request(path, opts.version.as_deref(), false, None)
            .await?;
        let data: serde_json::Value = response.json().await.map_err(|e| safe(native::error(e)))?;
        let field = |key| {
            data.get(key).and_then(|v| v.as_str()).ok_or_else(|| {
                native::error(std::io::Error::other("incomplete GCS object metadata"))
            })
        };
        if field("name")? != path.as_ref() {
            return Err(native::error(std::io::Error::other(
                "GCS object name mismatch",
            )));
        }
        let generation = field("generation")?.to_string();
        if opts.version.as_ref().is_some_and(|v| *v != generation) {
            return Err(native::error(std::io::Error::other(
                "GCS object generation mismatch",
            )));
        }
        let meta = ObjectMeta {
            location: path.clone(),
            size: field("size")?.parse().map_err(native::error)?,
            last_modified: chrono::DateTime::parse_from_rfc3339(field("updated")?)
                .map_err(native::error)?
                .with_timezone(&chrono::Utc),
            e_tag: Some(native::normalize_etag(field("etag")?)),
            version: Some(generation),
        };
        opts.check_preconditions(&meta)?;
        let range = opts
            .range
            .as_ref()
            .map(|r| r.as_range(meta.size).map_err(native::error))
            .transpose()?
            .unwrap_or(0..meta.size);
        let mut attributes = Attributes::new();
        for (name, key) in [
            ("contentType", Attribute::ContentType),
            ("contentEncoding", Attribute::ContentEncoding),
            ("contentLanguage", Attribute::ContentLanguage),
            ("contentDisposition", Attribute::ContentDisposition),
            ("cacheControl", Attribute::CacheControl),
            ("storageClass", Attribute::StorageClass),
        ] {
            if let Some(value) = data.get(name).and_then(|v| v.as_str()) {
                attributes.insert(key, value.to_string().into());
            }
        }
        if let Some(values) = data.get("metadata").and_then(|v| v.as_object()) {
            for (key, value) in values {
                if let Some(value) = value.as_str() {
                    attributes.insert(
                        Attribute::Metadata(key.clone().into()),
                        value.to_string().into(),
                    );
                }
            }
        }
        let stream = if opts.head || range.is_empty() {
            futures::stream::empty().boxed()
        } else {
            let partial = range.start != 0 || range.end != meta.size;
            let response = self
                .request(
                    path,
                    meta.version.as_deref(),
                    true,
                    partial.then_some(range.clone()),
                )
                .await?;
            if partial
                && (response.status() != http::StatusCode::PARTIAL_CONTENT
                    || response
                        .headers()
                        .get(http::header::CONTENT_RANGE)
                        .and_then(|v| v.to_str().ok())
                        != Some(
                            format!("bytes {}-{}/{}", range.start, range.end - 1, meta.size)
                                .as_str(),
                        ))
            {
                return Err(native::error(std::io::Error::other(
                    "invalid GCS range response",
                )));
            }
            let expected = range.end - range.start;
            let body = response.bytes_stream();
            // Validate raw byte count even for Content-Encoding responses. Dropping
            // the stream cancels the request; no object-size buffering is needed.
            futures::stream::try_unfold((body, 0u64), move |(mut body, received)| async move {
                match body.next().await {
                    Some(Ok(bytes)) => {
                        let received = received
                            .checked_add(bytes.len() as u64)
                            .filter(|n| *n <= expected)
                            .ok_or_else(|| {
                                native::error(std::io::Error::other(
                                    "GCS response exceeds requested length",
                                ))
                            })?;
                        Ok(Some((bytes, (body, received))))
                    }
                    Some(Err(error)) => Err(safe(native::error(error))),
                    None if received != expected => Err(native::error(std::io::Error::other(
                        "truncated GCS response",
                    ))),
                    None => Ok(None),
                }
            })
            .boxed()
        };
        let mut extensions = object_store::Extensions::new();
        if let Some(value) = data
            .get("metageneration")
            .and_then(|v| v.as_str())
            .and_then(|s| s.parse::<u64>().ok())
        {
            extensions.insert(crate::modtime::GcsMetageneration(value));
        }
        extensions.insert(crate::cloud_hash::Captured::Gcs(
            data.get("md5Hash").cloned(),
        ));
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream),
            meta,
            range,
            attributes,
            extensions,
        })
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner
            .list(prefix)
            .map(|item| item.map_err(safe))
            .boxed()
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await.map_err(safe)
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner
            .delete_stream(paths)
            .map(|item| item.map_err(safe))
            .boxed()
    }
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        opts: CopyOptions,
    ) -> object_store::Result<()> {
        if let Some(update) = opts.extensions.get::<crate::modtime::MetadataUpdate>() {
            if from != to {
                return Err(native::error(std::io::Error::other(
                    "metadata update requires one object",
                )));
            }
            let mut url = self.endpoint.clone();
            url.path_segments_mut()
                .map_err(|_| native::error(std::io::Error::other("invalid GCS origin")))?
                .clear()
                .extend([
                    "storage",
                    "v1",
                    "b",
                    &self.bucket,
                    "o",
                    from.as_ref(),
                    "copyTo",
                    "b",
                    &self.bucket,
                    "o",
                    to.as_ref(),
                ]);
            if let Some(generation) = &update.version {
                url.query_pairs_mut()
                    .append_pair("ifGenerationMatch", generation)
                    .append_pair("ifSourceGenerationMatch", generation);
            }
            if let Some(generation) = update.metageneration {
                url.query_pairs_mut()
                    .append_pair("ifMetagenerationMatch", &generation.to_string())
                    .append_pair("ifSourceMetagenerationMatch", &generation.to_string());
            }
            let metadata: std::collections::BTreeMap<_, _> = update
                .attributes
                .iter()
                .filter_map(|(key, value)| {
                    if let Attribute::Metadata(key) = key {
                        Some((key.to_string(), value.to_string()))
                    } else {
                        None
                    }
                })
                .collect();
            let mut resource = serde_json::json!({"metadata":metadata});
            for (key, value) in &update.attributes {
                let name = match key {
                    Attribute::ContentType => "contentType",
                    Attribute::ContentEncoding => "contentEncoding",
                    Attribute::ContentDisposition => "contentDisposition",
                    Attribute::ContentLanguage => "contentLanguage",
                    Attribute::CacheControl => "cacheControl",
                    Attribute::StorageClass => "storageClass",
                    _ => continue,
                };
                resource[name] = serde_json::Value::String(value.to_string());
            }
            let body = serde_json::to_vec(&resource).map_err(native::error)?;
            let mut request = http::Request::builder()
                .method("POST")
                .uri(url.as_str())
                .header("content-type", "application/json")
                .header("content-length", body.len());
            if let Some(etag) = &update.etag {
                request = request.header("if-match", etag);
            }
            let (mut parts, _) = request.body(()).map_err(native::error)?.into_parts();
            if let Some(signer) = &self.signer {
                signer.sign(&mut parts, None).await.map_err(|_| {
                    native::error(std::io::Error::other(
                        "GCS modification-time authorization failed",
                    ))
                })?;
            }
            parts.headers.remove(http::header::HOST);
            let response = self
                .client
                .request(parts.method, parts.uri.to_string())
                .headers(parts.headers)
                .body(body)
                .send()
                .await
                .map_err(|_| {
                    native::error(std::io::Error::other(
                        "GCS modification-time request failed",
                    ))
                })?;
            if !response.status().is_success() {
                return Err(native::error(std::io::Error::other(format!(
                    "GCS modification-time request failed: {}",
                    response.status()
                ))));
            }
            return Ok(());
        }
        self.inner.copy_opts(from, to, opts).await.map_err(safe)
    }
}
struct Upload {
    operator: Operator,
    path: Path,
    options: opendal::options::WriteOptions,
    temp: Option<tempfile::NamedTempFile>,
    file: Arc<tokio::sync::Mutex<tokio::fs::File>>,
    length: u64,
    finished: bool,
}
impl fmt::Debug for Upload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GcsUpload")
            .field("path", &self.path)
            .field("length", &self.length)
            .finish_non_exhaustive()
    }
}
#[async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        if self.finished {
            return futures::future::ready(Err(native::error(std::io::Error::other(
                "GCS upload already finished",
            ))))
            .boxed();
        }
        let offset = self.length;
        let Some(length) = offset.checked_add(data.content_length() as u64) else {
            return futures::future::ready(Err(native::error(std::io::Error::other(
                "GCS length overflow",
            ))))
            .boxed();
        };
        self.length = length;
        let file = self.file.clone();
        async move {
            let mut file = file.lock().await;
            file.seek(std::io::SeekFrom::Start(offset))
                .await
                .map_err(native::error)?;
            for bytes in data {
                file.write_all(&bytes).await.map_err(native::error)?;
            }
            Ok(())
        }
        .boxed()
    }
    async fn complete(&mut self) -> object_store::Result<PutResult> {
        if self.finished {
            return Err(native::error(std::io::Error::other(
                "GCS upload already finished",
            )));
        }
        self.finished = true;
        {
            let mut file = self.file.lock().await;
            file.flush().await.map_err(native::error)?;
            file.sync_all().await.map_err(native::error)?;
        }
        let temp = self
            .temp
            .take()
            .ok_or_else(|| native::error(std::io::Error::other("GCS spool missing")))?;
        let mut file = tokio::fs::File::open(temp.path())
            .await
            .map_err(native::error)?;
        let mut writer = self
            .operator
            .writer_options(
                &crate::tos_paths::encode(self.path.as_ref()),
                self.options.clone(),
            )
            .await
            .map_err(|e| safe(native::op_error(e, self.path.as_ref())))?;
        let result = async {
            let mut buffer = vec![0u8; 1024 * 1024];
            loop {
                let n = file.read(&mut buffer).await.map_err(native::error)?;
                if n == 0 {
                    break;
                }
                writer
                    .write(opendal::Buffer::from(buffer[..n].to_vec()))
                    .await
                    .map_err(|e| safe(native::op_error(e, self.path.as_ref())))?;
            }
            let meta = writer
                .close()
                .await
                .map_err(|e| safe(native::op_error(e, self.path.as_ref())))?;
            Ok(PutResult {
                e_tag: meta.etag().map(native::normalize_etag),
                version: meta.version().map(String::from),
                extensions: Default::default(),
            })
        }
        .await;
        if result.is_err() {
            let _ = writer.abort().await;
        }
        drop(temp);
        result
    }
    async fn abort(&mut self) -> object_store::Result<()> {
        self.finished = true;
        self.temp.take();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ini_auth_namespace_and_secrets() -> Result<()> {
        let text = "[cloud]\ntype=google cloud storage\naccess_token=private-fixture-token\nendpoint=https://storage.googleapis.com/storage/v1/\nencoding=None\n[alias]\ntype=alias\nremote=cloud:first/sub\n";
        let config = crate::config_ini::load(text, &BTreeMap::new())?;
        let endpoint = config.endpoint("cloud:first/sub", true)?;
        assert_eq!(endpoint, config.endpoint("alias:", true)?);
        assert_eq!(config.identity(&endpoint)?, "gcs|googleapis.com|first");
        assert!(!config.endpoints_overlap(&endpoint, &config.endpoint("cloud:second/sub", true)?)?);
        for output in [serde_json::to_string(&config)?, format!("{config:?}")] {
            assert!(!output.contains("private-fixture-token"));
        }
        let rotated = crate::config_ini::load(
            &text.replace("private-fixture-token", "rotated-fixture-token"),
            &BTreeMap::new(),
        )?;
        assert_eq!(config.fingerprint()?, rotated.fingerprint()?);
        assert_eq!(config.fingerprint()?, config.clone().fingerprint()?);
        for suffix in [
            "env_auth=true\n",
            "directory_markers=true\n",
            "token=private-unsupported-oauth\n",
            "encoding=Slash\n",
        ] {
            let unsupported = crate::config_ini::load(
                &(text.split("[alias]").next().unwrap().to_string() + suffix),
                &BTreeMap::new(),
            )?;
            let error = unsupported
                .endpoint("cloud:first/key", true)
                .unwrap_err()
                .to_string();
            assert!(!error.contains("private-unsupported-oauth"));
        }
        let anonymous = crate::config_ini::load(
            &(text.split("[alias]").next().unwrap().to_string()
                + "anonymous=true\nenv_auth=true\n"),
            &BTreeMap::new(),
        )?;
        assert!(anonymous.rclone_gcs["cloud"].anonymous);
        let env = BTreeMap::from([
            ("RCLONE_GCS_ACCESS_TOKEN".into(), "backend-token".into()),
            (
                "RCLONE_CONFIG_CLOUD_ACCESS_TOKEN".into(),
                "remote-token".into(),
            ),
        ]);
        let override_config = crate::config_ini::load(text, &env)?;
        let name = override_config.rclone_gcs["cloud"]
            .bearer_token_env
            .as_ref()
            .unwrap();
        assert_eq!(override_config.env(name)?, "backend-token");
        Ok(())
    }
    #[tokio::test]
    async fn authentication_errors_and_debug_redact_server_echoes() -> Result<()> {
        use object_store::ObjectStoreExt;
        let captured = Arc::new(Mutex::new(Vec::<String>::new()));
        let state = captured.clone();
        let app = axum::Router::new().fallback(move |request: axum::extract::Request| {
            let state = state.clone();
            async move {
                let auth = request
                    .headers()
                    .get("authorization")
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .to_string();
                state.lock().unwrap().push(auth.clone());
                (axum::http::StatusCode::FORBIDDEN, auth)
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let config = GcsConfig {
            bucket: "first".into(),
            endpoint: format!("http://{address}"),
            service_account_env: None,
            service_account_file: None,
            bearer_token_env: Some("SECRET".into()),
            anonymous: false,
            allow_http: true,
            object_acl: default_acl(),
            bucket_policy_only: false,
            storage_class: None,
        };
        let secret = "private-echoed-bearer";
        let store = config.store("", &|_| Ok(secret.into()), None)?;
        let err = store.head(&Path::parse("object")?).await.unwrap_err();
        assert!(matches!(err, Error::PermissionDenied { .. }));
        assert!(!format!("{store:?} {err:?} {err}").contains(secret));
        assert_eq!(captured.lock().unwrap()[0], format!("Bearer {secret}"));
        let err = store.list(None).next().await.unwrap().unwrap_err();
        assert!(!format!("{err:?} {err}").contains(secret));
        let mut invalid = config;
        invalid.service_account_env = Some("SECRET".into());
        invalid.bearer_token_env = None;
        let err = invalid.store("", &|_| Ok(secret.into()), None).unwrap_err();
        assert!(!format!("{err:?}").contains(secret));
        task.abort();
        Ok(())
    }
}

#[cfg(test)]
mod read_contract_tests {
    use super::*;
    #[tokio::test]
    async fn snapshot_generation_raw_encoding_and_invalid_body_rejection() -> Result<()> {
        use object_store::ObjectStoreExt;
        let mode = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let state = mode.clone();
        let app = axum::Router::new().fallback(move |request: axum::extract::Request| {
            let mode = state.load(std::sync::atomic::Ordering::SeqCst);
            async move {
                let query: BTreeMap<String, String> =
                    reqwest::Url::parse(&format!("http://fixture{}", request.uri()))
                        .unwrap()
                        .query_pairs()
                        .map(|(k, v)| (k.into_owned(), v.into_owned()))
                        .collect();
                let media = query.get("alt").is_some_and(|v| v == "media");
                assert_eq!(
                    request.headers()[http::header::ACCEPT_ENCODING],
                    if media { "gzip" } else { "identity" }
                );
                if media {
                    assert_eq!(
                        query["generation"], "11",
                        "media must select the metadata generation"
                    );
                    if request.headers().contains_key(http::header::RANGE) {
                        if mode == 1 {
                            return axum::http::Response::builder()
                                .status(200)
                                .body(axum::body::Body::from("abcdef"))
                                .unwrap();
                        }
                        return axum::http::Response::builder()
                            .status(206)
                            .header("Content-Range", "bytes 2-3/6")
                            .body(axum::body::Body::from("cd"))
                            .unwrap();
                    }
                    let bytes = match mode {
                        2 => "abc",
                        3 => "abcdefg",
                        _ => "abcdef",
                    };
                    axum::http::Response::builder()
                        .status(200)
                        .body(axum::body::Body::from(bytes))
                        .unwrap()
                } else {
                    if let Some(generation) = query.get("generation") {
                        assert_eq!(generation, "11");
                    }
                    axum::http::Response::builder()
                        .header("Content-Type", "application/json")
                        .body(axum::body::Body::from(
                            serde_json::json!({"name":"raw %2F &", "size":"6", "generation":"11",
                            "updated":"2026-11-22T00:00:00Z", "etag":"fixture"})
                            .to_string(),
                        ))
                        .unwrap()
                }
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let config: GcsConfig = serde_json::from_value(serde_json::json!({
            "bucket":"first", "endpoint":format!("http://{address}"), "allow_http":true, "anonymous":true }))?;
        let store = config.store("", &|_| anyhow::bail!("unexpected credential lookup"), None)?;
        let path = Path::parse("raw %2F &")?;
        let opts = GetOptions {
            version: Some("11".into()),
            range: Some(GetRange::Bounded(2..4)),
            ..Default::default()
        };
        assert_eq!(
            store
                .get_opts(&path, opts.clone())
                .await?
                .bytes()
                .await?
                .as_ref(),
            b"cd"
        );
        mode.store(1, std::sync::atomic::Ordering::SeqCst);
        assert!(store.get_opts(&path, opts).await.is_err());
        for bad in [2, 3] {
            mode.store(bad, std::sync::atomic::Ordering::SeqCst);
            assert!(store.get(&path).await?.bytes().await.is_err());
        }
        task.abort();
        Ok(())
    }
}
