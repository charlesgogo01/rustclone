//! Native TOS multipart operations with persistent upload IDs (TOS4, not S3).
use crate::{
    native::{self, ServiceConfig},
    storage::Config,
};
use anyhow::{Context, Result};
use async_trait::async_trait;
use object_store::{
    MultipartId, PutPayload, PutResult,
    multipart::{MultipartStore, PartId},
    path::Path,
};
use opendal::{Buffer, HttpTransporter};
use reqsign_core::{Context as SigningContext, Signer};
use reqsign_volcengine_tos::{
    Credential, RequestSigner, StaticCredentialProvider, percent_encode_path,
};
use std::fmt;

pub(crate) struct TosMultipart {
    governor: crate::adaptive::Governor,
    base: String,
    signer: Signer<Credential>,
    transport: HttpTransporter,
}
impl fmt::Debug for TosMultipart {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TosMultipart")
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}
impl TosMultipart {
    pub(crate) async fn set_time(
        &self,
        endpoint: &crate::model::Endpoint,
        object: &crate::model::Snapshot,
        time: &str,
    ) -> Result<()> {
        let key = if endpoint.root.is_empty() {
            object.key.clone()
        } else {
            format!("{}/{}", endpoint.root, object.key)
        };
        let url = format!("{}/{}?metadata", self.base, percent_encode_path(&key));
        let mut request = http::Request::builder()
            .method("POST")
            .uri(url)
            .header("content-length", "0")
            .header("x-tos-metadata-directive", "REPLACE_NEW")
            .header("x-tos-meta-mtime", crate::modtime::float_string(time)?);
        if let Some(etag) = &object.etag {
            request = request.header("if-match", etag);
        }
        self.send(request.body(Buffer::new())?).await?;
        Ok(())
    }
    pub(crate) fn new(config: &Config, service: &ServiceConfig) -> Result<Self> {
        let endpoint = service.validate()?;
        let ServiceConfig::TosNative {
            bucket,
            region,
            access_key_env,
            secret_key_env,
            session_token_env,
            ..
        } = service
        else {
            anyhow::bail!("native TOS configuration required")
        };
        let mut provider = StaticCredentialProvider::new(
            &config.env(access_key_env)?,
            &config.env(secret_key_env)?,
        );
        if let Some(name) = session_token_env {
            provider = provider.with_security_token(&config.env(name)?);
        }
        Ok(Self {
            governor: config.governor.clone(),
            base: format!(
                "https://{}.{}",
                bucket,
                endpoint.host_str().context("missing TOS host")?
            ),
            signer: Signer::new(SigningContext::new(), provider, RequestSigner::new(region)),
            transport: HttpTransporter::default(),
        })
    }
    #[cfg(test)]
    pub(crate) fn with_transport(mut self, transport: HttpTransporter) -> Self {
        self.transport = transport;
        self
    }
    pub(crate) async fn list_page(
        &self,
        prefix: &str,
        cursor: Option<&str>,
    ) -> Result<(object_store::ListResult, Option<String>)> {
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "PascalCase")]
        struct Page {
            is_truncated: bool,
            next_continuation_token: Option<String>,
            #[serde(default)]
            contents: Vec<Entry>,
        }
        #[derive(serde::Deserialize)]
        #[serde(rename_all = "PascalCase")]
        struct Entry {
            key: String,
            size: u64,
            last_modified: chrono::DateTime<chrono::Utc>,
            #[serde(rename = "ETag")]
            etag: Option<String>,
        }
        let _permit = self.governor.acquire().await;
        let mut query = vec![("list-type", "2".to_owned()), ("prefix", prefix.to_owned())];
        if let Some(t) = cursor {
            query.push(("continuation-token", t.to_owned()));
        }
        let response = self
            .request(http::Method::GET, &Path::default(), &query, Buffer::new())
            .await?;
        let page: Page = serde_json::from_slice(&response.into_body().to_bytes())?;
        let next = if page.is_truncated {
            Some(
                page.next_continuation_token
                    .context("TOS truncated page missing token")?,
            )
        } else {
            None
        };
        let mut objects = Vec::new();
        for entry in page.contents {
            anyhow::ensure!(
                entry.key.starts_with(prefix),
                "TOS returned object outside prefix"
            );
            if entry.key.ends_with('/') {
                continue;
            }
            objects.push(object_store::ObjectMeta {
                location: Path::parse(entry.key)?,
                size: entry.size,
                e_tag: entry.etag.as_deref().map(native::normalize_etag),
                last_modified: entry.last_modified,
                version: None,
            });
        }
        Ok((
            object_store::ListResult {
                objects,
                common_prefixes: vec![],
                extensions: Default::default(),
            },
            next,
        ))
    }
    async fn request(
        &self,
        method: http::Method,
        path: &Path,
        query: &[(&str, String)],
        body: Buffer,
    ) -> object_store::Result<http::Response<Buffer>> {
        let mut url = reqwest::Url::parse(&format!(
            "{}/{}",
            self.base,
            percent_encode_path(path.as_ref())
        ))
        .map_err(native::error)?;
        url.query_pairs_mut()
            .extend_pairs(query.iter().map(|(k, v)| (*k, v.as_str())));
        if let Some(q) = url.query() {
            let canonical = q.replace('+', "%20");
            url.set_query(Some(&canonical));
        }
        let request = http::Request::builder()
            .method(method)
            .uri(url.as_str())
            .header(http::header::CONTENT_LENGTH, body.len())
            .header(http::header::CONTENT_TYPE, "application/json")
            .body(body)
            .map_err(native::error)?;
        self.send(request).await
    }
    async fn send(
        &self,
        request: http::Request<Buffer>,
    ) -> object_store::Result<http::Response<Buffer>> {
        let path = request.uri().path().to_owned();
        let (mut parts, body) = request.into_parts();
        self.signer
            .sign(&mut parts, None)
            .await
            .map_err(native::error)?;
        parts.headers.remove(http::header::HOST);
        let started = std::time::Instant::now();
        let result = self
            .transport
            .send(http::Request::from_parts(parts, body))
            .await
            .map_err(native::error)?;
        self.governor
            .observe(result.status().as_u16(), started.elapsed());
        if result.status() == http::StatusCode::NOT_FOUND {
            return Err(object_store::Error::NotFound {
                path: path.to_string(),
                source: "TOS multipart upload not found".into(),
            });
        }
        // Do not include service response bodies, credentials or signed headers.
        if !result.status().is_success() {
            return Err(native::error(std::io::Error::other(format!(
                "TOS multipart request failed: {}",
                result.status()
            ))));
        }
        Ok(result)
    }
    fn parse(response: http::Response<Buffer>) -> object_store::Result<serde_json::Value> {
        serde_json::from_slice(&response.into_body().to_bytes()).map_err(native::error)
    }
}
#[async_trait]
impl MultipartStore for TosMultipart {
    async fn create_multipart_opts(
        &self,
        path: &Path,
        options: object_store::PutMultipartOptions,
    ) -> object_store::Result<MultipartId> {
        if options.attributes.is_empty() {
            return self.create_multipart(path).await;
        }
        let url = format!(
            "{}/{}?uploads",
            self.base,
            percent_encode_path(path.as_ref())
        );
        let mut request = http::Request::builder()
            .method("POST")
            .uri(url)
            .header("content-length", "0");
        for (key, value) in options.attributes.iter() {
            if let object_store::Attribute::Metadata(key) = key {
                request = request.header(format!("x-tos-meta-{key}"), value.as_ref());
            }
        }
        let response = self
            .send(request.body(Buffer::new()).map_err(native::error)?)
            .await?;
        Self::parse(response)?
            .get("UploadId")
            .and_then(|v| v.as_str())
            .map(String::from)
            .ok_or_else(|| native::error(std::io::Error::other("TOS response lacks UploadId")))
    }
    async fn create_multipart(&self, path: &Path) -> object_store::Result<MultipartId> {
        let response = self
            .request(
                http::Method::POST,
                path,
                &[("uploads", String::new())],
                Buffer::new(),
            )
            .await?;
        Self::parse(response)?
            .get("UploadId")
            .and_then(|v| v.as_str())
            .map(String::from)
            .ok_or_else(|| native::error(std::io::Error::other("TOS response lacks UploadId")))
    }
    async fn put_part(
        &self,
        path: &Path,
        id: &MultipartId,
        index: usize,
        data: PutPayload,
    ) -> object_store::Result<PartId> {
        if index >= 10_000 {
            return Err(native::error(std::io::Error::other(
                "invalid TOS part index",
            )));
        }
        let response = self
            .request(
                http::Method::PUT,
                path,
                &[
                    ("uploadId", id.clone()),
                    ("partNumber", (index + 1).to_string()),
                ],
                data.into_iter().collect(),
            )
            .await?;
        let etag = response
            .headers()
            .get(http::header::ETAG)
            .and_then(|v| v.to_str().ok())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| native::error(std::io::Error::other("TOS part response lacks ETag")))?;
        Ok(PartId {
            content_id: etag.trim_matches('"').into(),
        })
    }
    async fn complete_multipart(
        &self,
        path: &Path,
        id: &MultipartId,
        parts: Vec<PartId>,
    ) -> object_store::Result<PutResult> {
        let parts: Vec<_> = parts
            .into_iter()
            .enumerate()
            .map(|(i, p)| serde_json::json!({"PartNumber":i+1,"ETag":p.content_id}))
            .collect();
        let response = self
            .request(
                http::Method::POST,
                path,
                &[("uploadId", id.clone())],
                Buffer::from(
                    serde_json::to_vec(&serde_json::json!({"Parts":parts}))
                        .map_err(native::error)?,
                ),
            )
            .await?;
        let value = Self::parse(response)?;
        Ok(PutResult {
            extensions: Default::default(),
            e_tag: value.get("ETag").and_then(|v| v.as_str()).map(String::from),
            version: value
                .get("VersionId")
                .and_then(|v| v.as_str())
                .map(String::from),
        })
    }
    async fn abort_multipart(&self, path: &Path, id: &MultipartId) -> object_store::Result<()> {
        self.request(
            http::Method::DELETE,
            path,
            &[("uploadId", id.clone())],
            Buffer::new(),
        )
        .await?;
        Ok(())
    }
}
