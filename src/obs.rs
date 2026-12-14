//! Huawei OBS via its S3 V4 compatibility API: unsigned payloads and native V1 listing.
use crate::{
    model::Endpoint,
    storage::{Config, Remote},
};
use anyhow::{Result, ensure};
use async_trait::async_trait;
use futures::{
    StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use object_store::{
    aws::{AmazonS3, AwsAuthorizer},
    client::{HttpConnector, HttpRequestBody, ReqwestConnector},
    path::Path,
    *,
};
use serde::Deserialize;
use std::{fmt, sync::Arc};
pub(crate) fn uses(config: &Config, endpoint: &Endpoint) -> Result<bool> {
    let Some(name) = &endpoint.remote else {
        return Ok(false);
    };
    if let Some((_, base)) = crate::crypt::definition(config, name)? {
        return uses(config, &base);
    }
    Ok(config.remote(name).is_ok_and(|r| r.kind == "obs"))
}
pub(crate) fn origin(remote: &Remote) -> String {
    remote
        .endpoint
        .clone()
        .unwrap_or_else(|| format!("https://obs.{}.myhuaweicloud.com", remote.region))
}
pub(crate) fn wrap(config: &Config, remote: &Remote) -> Result<Arc<dyn ObjectStore>> {
    Ok(Arc::new(ObsStore::new(config, remote.clone())?))
}
#[derive(Clone)]
pub(crate) struct ObsStore {
    governor: crate::adaptive::Governor,
    inner: Arc<AmazonS3>,
    list_client: object_store::client::HttpClient,
    remote: Remote,
}
impl fmt::Debug for ObsStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ObsStore(credentials redacted)")
    }
}
impl fmt::Display for ObsStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Rust native Huawei OBS S3-V4")
    }
}
#[derive(Default, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Page {
    #[serde(default)]
    is_truncated: bool,
    #[serde(default)]
    next_marker: Option<String>,
    #[serde(default)]
    encoding_type: Option<String>,
    #[serde(default, rename = "Contents")]
    objects: Vec<Entry>,
    #[serde(default)]
    common_prefixes: Vec<Prefix>,
}
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Entry {
    key: String,
    size: u64,
    last_modified: String,
    #[serde(rename = "ETag")]
    etag: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Prefix {
    prefix: String,
}
fn failure(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Error {
    Error::Generic {
        store: "obs",
        source: error.into(),
    }
}
impl ObsStore {
    pub(crate) fn new(config: &Config, remote: Remote) -> Result<Self> {
        Ok(Self {
            inner: Arc::new(config.s3(&remote)?),
            list_client: ReqwestConnector::default()
                .connect(&ClientOptions::new().with_allow_http(remote.allow_http))?,
            governor: config.governor.clone(),
            remote,
        })
    }
    pub(crate) async fn page(
        &self,
        prefix: &str,
        marker: Option<&str>,
        delimiter: bool,
    ) -> Result<(ListResult, Option<String>)> {
        let mut url = reqwest::Url::parse(&origin(&self.remote))?;
        if self.remote.virtual_hosted {
            url.set_host(Some(&format!(
                "{}.{}",
                self.remote.bucket,
                url.host_str().unwrap()
            )))?;
        } else {
            url.path_segments_mut()
                .map_err(|_| anyhow::anyhow!("invalid OBS endpoint"))?
                .pop_if_empty()
                .push(&self.remote.bucket);
        }
        url.query_pairs_mut()
            .append_pair("prefix", prefix)
            .append_pair("max-keys", "1000");
        if let Some(marker) = marker {
            url.query_pairs_mut().append_pair("marker", marker);
        }
        if delimiter {
            url.query_pairs_mut().append_pair("delimiter", "/");
        }
        // SigV4 query strings encode spaces as %20. Form-style '+' can disagree
        // with the service's canonical query once a raw object key is a marker.
        let query = url.query().unwrap_or_default().replace('+', "%20");
        url.set_query(Some(&query));
        let mut request = http::Request::builder()
            .method("GET")
            .uri(url.as_str())
            .body(HttpRequestBody::empty())?;
        if !self.remote.unsigned {
            let credential = self.inner.credentials().get_credential().await?;
            AwsAuthorizer::new(&credential, "s3", &self.remote.region)
                .with_sign_payload(false)
                .try_authorize(&mut request, None)?;
        }
        let _permit = self.governor.acquire().await;
        let start = std::time::Instant::now();
        let response = self
            .list_client
            .execute(request)
            .await
            .map_err(|_| anyhow::anyhow!("OBS listing request failed"))?;
        self.governor
            .observe(response.status().as_u16(), start.elapsed());
        ensure!(
            response.status().is_success(),
            "OBS listing failed: {}",
            response.status()
        );
        let body = response
            .into_body()
            .bytes()
            .await
            .map_err(|_| anyhow::anyhow!("OBS listing response failed"))?;
        let page: Page = quick_xml::de::from_reader(body.as_ref())?;
        let decode = |key: String| -> Result<String> {
            if page.encoding_type.as_deref() == Some("url") {
                Ok(urlencoding_decode(&key)?)
            } else {
                Ok(key)
            }
        };
        let mut result = ListResult {
            objects: Vec::new(),
            common_prefixes: Vec::new(),
            extensions: Default::default(),
        };
        let mut last = None;
        for item in page.objects {
            let key = decode(item.key)?;
            ensure!(
                key.starts_with(prefix),
                "OBS returned object outside requested prefix"
            );
            if last.as_ref().is_none_or(|s: &String| s < &key) {
                last = Some(key.clone());
            }
            result.objects.push(ObjectMeta {
                location: Path::parse(key)?,
                size: item.size,
                last_modified: chrono::DateTime::parse_from_rfc3339(&item.last_modified)?.to_utc(),
                e_tag: item.etag,
                version: None,
            });
        }
        for entry in page.common_prefixes {
            let key = decode(entry.prefix)?;
            ensure!(
                key.starts_with(prefix),
                "OBS returned prefix outside requested prefix"
            );
            if last.as_ref().is_none_or(|s: &String| s < &key) {
                last = Some(key.clone());
            }
            result.common_prefixes.push(Path::parse(key)?);
        }
        let next = if page.is_truncated {
            let next = page
                .next_marker
                .filter(|s| !s.is_empty())
                .map(decode)
                .transpose()?
                .or(last)
                .ok_or_else(|| {
                    anyhow::anyhow!("truncated OBS listing has no continuation marker")
                })?;
            ensure!(
                marker.is_none_or(|m| next.as_str() > m),
                "OBS listing marker did not advance"
            );
            Some(next)
        } else {
            None
        };
        Ok((result, next))
    }
}
fn urlencoding_decode(key: &str) -> Result<String> {
    // A listing's encoding-type=url uses percent encoding; '+' stays literal.
    let mut bytes = Vec::with_capacity(key.len());
    let mut i = 0;
    let input = key.as_bytes();
    while i < input.len() {
        if input[i] == b'%' {
            ensure!(i + 2 < input.len(), "invalid OBS percent encoding");
            let value = u8::from_str_radix(std::str::from_utf8(&input[i + 1..i + 3])?, 16)?;
            bytes.push(value);
            i += 3;
        } else {
            bytes.push(input[i]);
            i += 1;
        }
    }
    Ok(String::from_utf8(bytes)?)
}
#[async_trait]
impl ObjectStore for ObsStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(path, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
        self.inner.get_opts(path, opts).await
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let prefix = prefix.map(|p| format!("{p}/")).unwrap_or_default();
        stream::try_unfold(
            (self.clone(), prefix, None, false),
            |(store, prefix, marker, done)| async move {
                if done {
                    return Ok::<_, object_store::Error>(None);
                };
                let (page, next) = store
                    .page(&prefix, marker.as_deref(), false)
                    .await
                    .map_err(failure)?;
                let done = next.is_none();
                Ok(Some((
                    stream::iter(page.objects.into_iter().map(Ok)),
                    (store, prefix, next, done),
                )))
            },
        )
        .try_flatten()
        .boxed()
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let prefix = prefix.map(|p| format!("{p}/")).unwrap_or_default();
        let mut marker = None;
        let mut result = ListResult {
            objects: Vec::new(),
            common_prefixes: Vec::new(),
            extensions: Default::default(),
        };
        loop {
            let (page, next) = self
                .page(&prefix, marker.as_deref(), true)
                .await
                .map_err(failure)?;
            result.objects.extend(page.objects);
            result.common_prefixes.extend(page.common_prefixes);
            marker = next;
            if marker.is_none() {
                break;
            }
        }
        result.common_prefixes.sort();
        result.common_prefixes.dedup();
        Ok(result)
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(paths)
    }
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        opts: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}
