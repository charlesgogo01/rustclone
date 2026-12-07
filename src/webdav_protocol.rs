//! Direct HTTP operations preserve names which high-level path normalizers trim.
use super::Publisher;
use crate::{native, storage};
use chrono::{DateTime, Utc};
use futures::{StreamExt, TryStreamExt, stream};
use object_store::{path::Path, *};
use serde::Deserialize;

fn error(message: impl Into<String>) -> object_store::Error {
    native::error(std::io::Error::other(message.into()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Router,
        body::Body,
        extract::State,
        http::{Method, Response as HttpResponse},
        routing::any,
    };
    use std::sync::{
        Arc,
        atomic::{AtomicU8, AtomicUsize, Ordering},
    };
    #[tokio::test]
    async fn publication_preserves_reserved_characters_on_a_conforming_server() -> anyhow::Result<()>
    {
        use axum::extract::Request;
        use std::collections::BTreeMap;
        let objects = Arc::new(tokio::sync::Mutex::new(BTreeMap::<String, Vec<u8>>::new()));
        let state = objects.clone();
        let app = Router::new().fallback(any(move |request: Request| {
            let objects = state.clone();
            async move {
                let path = Path::from_url_path(request.uri().path()).unwrap().to_string();
                let method = request.method().as_str().to_owned();
                let destination = request.headers().get("Destination").cloned();
                let mut status = 201;
                let mut body = String::new();
                match method.as_str() {
                    "MKCOL" => {}
                    "PUT" => {
                        let data = axum::body::to_bytes(request.into_body(), 1024).await.unwrap();
                        objects.lock().await.insert(path, data.to_vec());
                    }
                    "MOVE" => {
                        let destination = destination.unwrap();
                        let destination = reqwest::Url::parse(destination.to_str().unwrap()).unwrap();
                        assert!(destination.query().is_none() && destination.fragment().is_none());
                        assert!(destination.path().contains("%3B"));
                        let target = Path::from_url_path(destination.path()).unwrap().to_string();
                        let mut objects = objects.lock().await;
                        let value = objects.remove(&path).unwrap();
                        objects.insert(target, value);
                    }
                    "PROPFIND" => {
                        status = 207;
                        let size = objects.lock().await.get(&path).unwrap().len();
                        body = format!("<d:multistatus xmlns:d=\"DAV:\"><d:response><d:href>{}</d:href><d:propstat><d:prop><d:resourcetype/><d:getcontentlength>{size}</d:getcontentlength></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response></d:multistatus>", request.uri().path());
                    }
                    _ => panic!("unexpected method {method}"),
                }
                HttpResponse::builder().status(status).body(Body::from(body)).unwrap()
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let config = crate::native::ServiceConfig::Webdav {
            endpoint: format!("http://{}/dav", listener.local_addr()?),
            username_env: None,
            password_env: None,
            bearer_token_env: None,
            allow_http: true,
        };
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let publisher = Publisher::new(&config, "root ", &|_| {
            anyhow::bail!("unexpected credential")
        })?;
        let path = Path::parse(" leading / child & #;.txt %2F ")?;
        publisher
            .put(
                &path,
                PutPayload::from_static(b"raw bytes"),
                PutOptions::default(),
            )
            .await?;
        let values = objects.lock().await;
        assert_eq!(values.len(), 1);
        assert_eq!(
            values
                .get("dav/root / leading / child & #;.txt %2F ")
                .unwrap(),
            b"raw bytes"
        );
        server.abort();
        Ok(())
    }
    #[tokio::test]
    async fn ignored_ranges_truncated_streams_and_collection_deletion_fail_closed()
    -> anyhow::Result<()> {
        let mode = Arc::new(AtomicU8::new(0));
        let deletions = Arc::new(AtomicUsize::new(0));
        let state = (mode.clone(), deletions.clone());
        let app=Router::new().route("/dav/file",any(|State((mode,deletions)):State<(Arc<AtomicU8>,Arc<AtomicUsize>)>,method:Method|async move{
            let current=mode.load(Ordering::SeqCst);
            if method.as_str()=="PROPFIND" {
                let resource=if current==3{"<d:collection/>"}else{""};
                let xml=format!("<d:multistatus xmlns:d=\"DAV:\"><d:response><d:href>/dav/file</d:href><d:propstat><d:prop><d:resourcetype>{resource}</d:resourcetype><d:getcontentlength>6</d:getcontentlength><d:getlastmodified>Sat, 21 Nov 2026 00:00:00 GMT</d:getlastmodified><d:getetag>&quot;tag&quot;</d:getetag></d:prop><d:status>HTTP/1.1 200 OK</d:status></d:propstat><d:propstat><d:prop><d:getcontentlength/></d:prop><d:status>HTTP/1.1 404 Not Found</d:status></d:propstat></d:response></d:multistatus>");
                return HttpResponse::builder().status(207).body(Body::from(xml)).unwrap()
            }
            if method==Method::DELETE {deletions.fetch_add(1,Ordering::SeqCst);}
            let mut response=HttpResponse::builder().status(if current==2 {206}else{200});
            if current==2 {response=response.header("Content-Range","bytes 0-2/6");}
            response.body(Body::from(if current==1{"abc"}else{"abcdef"})).unwrap()
        })).with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let config = crate::native::ServiceConfig::Webdav {
            endpoint: format!("http://{address}/dav"),
            username_env: None,
            password_env: None,
            bearer_token_env: None,
            allow_http: true,
        };
        let publisher = Publisher::new(&config, "", &|_| {
            anyhow::bail!("unexpected credential lookup")
        })?;
        let path = Path::parse("file")?;
        let options = || GetOptions {
            range: Some(GetRange::Bounded(2..5)),
            ..Default::default()
        };
        assert_eq!(
            publisher
                .read_raw(&path, options())
                .await?
                .bytes()
                .await?
                .as_ref(),
            b"cde"
        );
        mode.store(1, Ordering::SeqCst);
        assert!(
            publisher
                .read_raw(&path, GetOptions::default())
                .await?
                .bytes()
                .await
                .is_err()
        );
        mode.store(2, Ordering::SeqCst);
        assert!(publisher.read_raw(&path, options()).await.is_err());
        mode.store(3, Ordering::SeqCst);
        assert!(publisher.delete_raw(&path).await.is_err());
        assert_eq!(deletions.load(Ordering::SeqCst), 0);
        server.abort();
        Ok(())
    }
}
fn missing(path: &str) -> object_store::Error {
    object_store::Error::NotFound {
        path: path.into(),
        source: std::io::Error::other("WebDAV path not found").into(),
    }
}
fn decoded(url: &reqwest::Url) -> object_store::Result<Path> {
    Ok(Path::from_url_path(url.path())?)
}

#[derive(Default, Deserialize)]
struct ResourceType {
    #[serde(default)]
    collection: Option<()>,
}
#[derive(Default, Deserialize)]
struct Properties {
    #[serde(default)]
    resourcetype: Option<ResourceType>,
    #[serde(default)]
    getcontentlength: Option<String>,
    #[serde(default)]
    getlastmodified: Option<String>,
    #[serde(default)]
    getetag: Option<String>,
}
#[derive(Deserialize)]
struct PropStat {
    status: String,
    prop: Properties,
}
#[derive(Deserialize)]
struct Response {
    href: String,
    #[serde(default)]
    propstat: Vec<PropStat>,
}
#[derive(Deserialize)]
struct MultiStatus {
    #[serde(rename = "response", default)]
    responses: Vec<Response>,
}
struct Entry {
    path: Path,
    directory: bool,
    properties: Properties,
}
impl Entry {
    fn meta(self, location: Path) -> object_store::Result<ObjectMeta> {
        let modified = self
            .properties
            .getlastmodified
            .as_deref()
            .map(DateTime::parse_from_rfc2822)
            .transpose()
            .map_err(native::error)?
            .map(|d| d.with_timezone(&Utc))
            .unwrap_or_default();
        Ok(ObjectMeta {
            location,
            size: if self.directory {
                0
            } else {
                self.properties
                    .getcontentlength
                    .ok_or_else(|| error("WebDAV file lacks content length"))?
                    .parse::<u64>()
                    .map_err(native::error)?
            },
            last_modified: modified,
            e_tag: self
                .properties
                .getetag
                .as_deref()
                .map(native::normalize_etag),
            version: None,
        })
    }
}
impl Publisher {
    async fn propfind_raw(&self, url: reqwest::Url, depth: u8) -> object_store::Result<Vec<Entry>> {
        let response=self.client.request(reqwest::Method::from_bytes(b"PROPFIND").unwrap(),url.clone())
            .header("Depth",depth.to_string()).header(reqwest::header::CONTENT_TYPE,"application/xml")
            .body("<?xml version=\"1.0\"?><d:propfind xmlns:d=\"DAV:\"><d:prop><d:resourcetype/><d:getcontentlength/><d:getlastmodified/><d:getetag/></d:prop></d:propfind>")
            .send().await.map_err(native::error)?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Err(missing(url.path()));
        }
        if !matches!(response.status().as_u16(), 200 | 207) {
            return Err(error(format!(
                "WebDAV PROPFIND returned {}",
                response.status()
            )));
        }
        let xml = response.text().await.map_err(native::error)?;
        let multistatus: MultiStatus = quick_xml::de::from_str(&xml)
            .map_err(|e| error(format!("invalid WebDAV multistatus XML: {e}")))?;
        let mut result = vec![];
        for item in multistatus.responses {
            let href = url.join(&item.href).map_err(native::error)?;
            if href.origin() != url.origin() || href.query().is_some() || href.fragment().is_some()
            {
                return Err(error("WebDAV href leaves the requested server"));
            }
            let mut properties = Properties::default();
            let mut found = false;
            for p in item.propstat {
                if p.status.split_whitespace().nth(1) != Some("200") {
                    continue;
                }
                found = true;
                if p.prop.resourcetype.is_some() {
                    properties.resourcetype = p.prop.resourcetype
                }
                if p.prop.getcontentlength.is_some() {
                    properties.getcontentlength = p.prop.getcontentlength
                }
                if p.prop.getlastmodified.is_some() {
                    properties.getlastmodified = p.prop.getlastmodified
                }
                if p.prop.getetag.is_some() {
                    properties.getetag = p.prop.getetag
                }
            }
            if !found || properties.resourcetype.is_none() {
                return Err(error("WebDAV did not confirm readable resource properties"));
            }
            let directory = properties
                .resourcetype
                .as_ref()
                .unwrap()
                .collection
                .is_some();
            result.push(Entry {
                path: decoded(&href)?,
                directory,
                properties,
            });
        }
        Ok(result)
    }
    async fn directory_url(&self, url: reqwest::Url) -> object_store::Result<()> {
        let path = decoded(&url)?;
        let entry = self
            .propfind_raw(url, 0)
            .await?
            .into_iter()
            .find(|e| e.path == path)
            .ok_or_else(|| error("WebDAV response lacks the requested collection"))?;
        if !entry.directory {
            return Err(error("WebDAV path is not a collection"));
        }
        Ok(())
    }
    pub(crate) async fn stat_raw(&self, path: &Path) -> object_store::Result<(ObjectMeta, bool)> {
        let url = self.url(path)?;
        let full = decoded(&url)?;
        let entry = self
            .propfind_raw(url, 0)
            .await?
            .into_iter()
            .find(|e| e.path == full)
            .ok_or_else(|| error("WebDAV response lacks the requested resource"))?;
        let directory = entry.directory;
        Ok((entry.meta(path.clone())?, directory))
    }
    pub(crate) async fn create_parents_raw(&self, target: &Path) -> object_store::Result<()> {
        let parent = target.as_ref().rsplit_once('/').map_or("", |(p, _)| p);
        let parts = self
            .root
            .split('/')
            .chain(parent.split('/'))
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>();
        if parts.is_empty() {
            return self.directory_url(self.base.clone()).await;
        }
        for count in 1..=parts.len() {
            let mut url = self.base.clone();
            url.path_segments_mut()
                .map_err(|_| error("invalid WebDAV base URL"))?
                .pop_if_empty()
                .extend(parts[..count].iter().copied())
                .push("");
            super::escape_path(&mut url);
            let response = self
                .client
                .request(reqwest::Method::from_bytes(b"MKCOL").unwrap(), url.clone())
                .send()
                .await
                .map_err(native::error)?;
            if !response.status().is_success() {
                self.directory_url(url).await?;
            }
        }
        Ok(())
    }
    pub(crate) async fn list_raw(
        &self,
        prefix: Option<&Path>,
        recursive: bool,
    ) -> object_store::Result<ListResult> {
        let mut pending = vec![prefix.cloned().unwrap_or_default()];
        let base = decoded(&self.url(&Path::default())?)?.to_string();
        let mut result = ListResult {
            objects: vec![],
            common_prefixes: vec![],
            extensions: Default::default(),
        };
        while let Some(prefix) = pending.pop() {
            let mut url = self.url(&prefix)?;
            if !url.path().ends_with('/') {
                url.set_path(&format!("{}/", url.path()));
            }
            let full = decoded(&url)?;
            let entries = self.propfind_raw(url, 1).await?;
            if !entries.iter().any(|e| e.path == full && e.directory) {
                return Err(error(
                    "WebDAV listing did not confirm the source collection",
                ));
            }
            for entry in entries {
                if entry.path == full {
                    continue;
                }
                let full_path = entry.path.as_ref();
                let relative = if base.is_empty() {
                    full_path
                } else {
                    full_path
                        .strip_prefix(&format!("{base}/"))
                        .ok_or_else(|| error("WebDAV listing leaves the configured root"))?
                };
                storage::validate_key(relative, false).map_err(|e| error(e.to_string()))?;
                let child = if prefix.as_ref().is_empty() {
                    relative
                } else {
                    relative
                        .strip_prefix(&format!("{prefix}/"))
                        .ok_or_else(|| error("WebDAV listing leaves requested prefix"))?
                };
                if child.contains('/') {
                    return Err(error("WebDAV Depth:1 response contains a nested resource"));
                }
                if super::is_staging(relative) {
                    continue;
                }
                let path = Path::parse(relative)?;
                if entry.directory {
                    if recursive {
                        pending.push(path)
                    } else {
                        result.common_prefixes.push(path)
                    }
                } else {
                    result.objects.push(entry.meta(path)?);
                }
            }
        }
        result.objects.sort_by(|a, b| a.location.cmp(&b.location));
        result.common_prefixes.sort();
        Ok(result)
    }
    pub(crate) async fn read_raw(
        &self,
        path: &Path,
        opts: GetOptions,
    ) -> object_store::Result<GetResult> {
        if opts.version.is_some() {
            return Err(error("WebDAV does not provide object versions"));
        }
        let (meta, directory) = self.stat_raw(path).await?;
        if directory {
            return Err(missing(path.as_ref()));
        }
        opts.check_preconditions(&meta)?;
        let range = opts
            .range
            .as_ref()
            .map(|r| r.as_range(meta.size).map_err(native::error))
            .transpose()?
            .unwrap_or(0..meta.size);
        let payload = if opts.head || range.is_empty() {
            GetResultPayload::Stream(stream::empty().boxed())
        } else {
            let partial = range.start != 0 || range.end != meta.size;
            let mut request = self.client.get(self.url(path)?);
            if let Some(etag) = opts.if_match.as_ref().or(meta.e_tag.as_ref()) {
                request = request.header(reqwest::header::IF_MATCH, etag);
            }
            if partial {
                request = request.header(
                    reqwest::header::RANGE,
                    format!("bytes={}-{}", range.start, range.end - 1),
                );
            }
            let response = request.send().await.map_err(native::error)?;
            if response.status() == reqwest::StatusCode::PRECONDITION_FAILED {
                return Err(object_store::Error::Precondition {
                    path: path.to_string(),
                    source: std::io::Error::other("WebDAV conditional read failed").into(),
                });
            }
            if response.status() == reqwest::StatusCode::NOT_FOUND {
                return Err(missing(path.as_ref()));
            }
            let ranged = response.status() == reqwest::StatusCode::PARTIAL_CONTENT;
            if ranged {
                let expected = format!("bytes {}-{}/{}", range.start, range.end - 1, meta.size);
                if response
                    .headers()
                    .get(reqwest::header::CONTENT_RANGE)
                    .and_then(|v| v.to_str().ok())
                    != Some(&expected)
                {
                    return Err(error("WebDAV returned an inconsistent byte range"));
                }
            } else if response.status() != reqwest::StatusCode::OK {
                return Err(error(format!("WebDAV GET returned {}", response.status())));
            }
            let skip = if ranged { 0 } else { range.start };
            let remaining = range.end - range.start;
            let output = stream::try_unfold(
                (response.bytes_stream().boxed(), skip, remaining),
                |(mut input, mut skip, remaining)| async move {
                    if remaining == 0 {
                        return Ok(None);
                    }
                    while let Some(bytes) = input.try_next().await.map_err(native::error)? {
                        let drop = skip.min(bytes.len() as u64) as usize;
                        skip -= drop as u64;
                        let count = remaining.min((bytes.len() - drop) as u64) as usize;
                        if count == 0 {
                            continue;
                        }
                        return Ok(Some((
                            bytes.slice(drop..drop + count),
                            (input, skip, remaining - count as u64),
                        )));
                    }
                    Err(error("WebDAV stream ended before expected length"))
                },
            );
            GetResultPayload::Stream(output.boxed())
        };
        Ok(GetResult {
            payload,
            meta,
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }
    pub(crate) async fn delete_raw(&self, path: &Path) -> object_store::Result<()> {
        let (metadata, directory) = match self.stat_raw(path).await {
            Ok(value) => value,
            Err(object_store::Error::NotFound { .. }) => return Ok(()),
            Err(error) => return Err(error),
        };
        if directory {
            return Err(error("object deletion cannot remove a WebDAV collection"));
        }
        let mut request = self.client.delete(self.url(path)?);
        if let Some(etag) = metadata.e_tag.filter(|e| !e.starts_with("W/")) {
            request = request.header(reqwest::header::IF_MATCH, etag);
        }
        let response = request.send().await.map_err(native::error)?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(());
        }
        if !response.status().is_success() {
            return Err(error(format!(
                "WebDAV DELETE returned {}",
                response.status()
            )));
        }
        Ok(())
    }
    pub(crate) async fn copy_raw(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        storage::validate_key(to.as_ref(), false).map_err(|e| error(e.to_string()))?;
        if super::is_staging(to.as_ref()) {
            return Err(error("reserved WebDAV staging filename"));
        }
        if self.stat_raw(from).await?.1 {
            return Err(error("object copy cannot copy a WebDAV collection"));
        }
        self.create_parents_raw(to).await?;
        let response = self
            .client
            .request(
                reqwest::Method::from_bytes(b"COPY").unwrap(),
                self.url(from)?,
            )
            .header("Destination", self.url(to)?.as_str())
            .header("Overwrite", "T")
            .send()
            .await
            .map_err(native::error)?;
        if !response.status().is_success() {
            return Err(error(format!("WebDAV COPY returned {}", response.status())));
        }
        Ok(())
    }
}
