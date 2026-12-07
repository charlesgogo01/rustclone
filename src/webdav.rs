//! WebDAV writes spool to disk, stream to a temporary remote object, then publish with MOVE.
//! OpenDAL's one-shot WebDAV writer otherwise retains the whole object in memory.
use crate::{
    native::{self, ServiceConfig},
    storage,
};
use async_trait::async_trait;
use futures::{FutureExt, stream};
use object_store::{path::Path, *};
use std::{fmt, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncSeekExt, AsyncWriteExt},
    sync::Mutex,
};
use tokio_util::io::ReaderStream;
#[path = "webdav_protocol.rs"]
mod protocol;
fn escape_path(url: &mut reqwest::Url) {
    use std::fmt::Write;
    let mut path = String::new();
    for byte in url.path().bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~/%".contains(&byte) {
            path.push(byte as char)
        } else {
            write!(&mut path, "%{byte:02X}").unwrap();
        }
    }
    url.set_path(&path);
}

pub(crate) fn is_staging(path: &str) -> bool {
    path.rsplit('/')
        .next()
        .and_then(|n| n.strip_prefix(".rustclone-upload-"))
        .and_then(|n| n.strip_suffix(".partial"))
        .is_some_and(|n| uuid::Uuid::parse_str(n).is_ok())
}

#[derive(Clone)]
pub(crate) struct Publisher {
    base: reqwest::Url,
    root: String,
    client: reqwest::Client,
}
impl fmt::Debug for Publisher {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebdavPublisher")
            .field("endpoint", &self.base)
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}
impl Publisher {
    pub(crate) fn new(
        config: &ServiceConfig,
        root: &str,
        env: &impl Fn(&str) -> anyhow::Result<String>,
    ) -> anyhow::Result<Self> {
        let ServiceConfig::Webdav {
            username_env,
            password_env,
            bearer_token_env,
            ..
        } = config
        else {
            anyhow::bail!("not a WebDAV config")
        };
        let mut base = config.validate()?;
        if !base.path().ends_with('/') {
            base.set_path(&format!("{}/", base.path()));
        }
        escape_path(&mut base);
        let mut headers = reqwest::header::HeaderMap::new();
        // Build authentication using reqwest, which marks Authorization as sensitive.
        let auth_client = reqwest::Client::new();
        let mut request = auth_client.get(base.clone());
        if let (Some(user), Some(password)) = (username_env, password_env) {
            request = request.basic_auth(env(user)?, Some(env(password)?));
        }
        if let Some(token) = bearer_token_env {
            request = request.bearer_auth(env(token)?);
        }
        if let Some(auth) = request
            .build()?
            .headers()
            .get(reqwest::header::AUTHORIZATION)
        {
            headers.insert(reqwest::header::AUTHORIZATION, auth.clone());
        }
        let client = reqwest::Client::builder()
            .default_headers(headers)
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_secs(60))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self {
            base,
            root: root.into(),
            client,
        })
    }
    fn url(&self, path: &Path) -> object_store::Result<reqwest::Url> {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .map_err(|_| native::error(std::io::Error::other("invalid WebDAV base URL")))?
            .pop_if_empty()
            .extend(self.root.split('/').filter(|s| !s.is_empty()))
            .extend(path.as_ref().split('/'));
        escape_path(&mut url);
        Ok(url)
    }
    fn check_attributes(attrs: &Attributes) -> object_store::Result<()> {
        if attrs
            .iter()
            .any(|(key, _)| !matches!(key, Attribute::ContentType))
        {
            return Err(object_store::Error::NotSupported {
                source: std::io::Error::other(
                    "WebDAV publishing currently supports Content-Type only",
                )
                .into(),
            });
        }
        Ok(())
    }
    pub(crate) async fn put(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        Self::check_attributes(&opts.attributes)?;
        if matches!(opts.mode, PutMode::Update(_)) {
            return Err(object_store::Error::NotSupported {
                source: std::io::Error::other("conditional WebDAV update is not implemented")
                    .into(),
            });
        }
        let length = payload.content_length() as u64;
        let body = reqwest::Body::wrap_stream(stream::iter(
            payload.into_iter().map(Ok::<_, std::io::Error>),
        ));
        self.publish(
            path,
            body,
            length,
            &opts.attributes,
            matches!(opts.mode, PutMode::Create),
        )
        .await
    }
    pub(crate) fn multipart(
        self: &Arc<Self>,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Self::check_attributes(&opts.attributes)?;
        let temp = tempfile::NamedTempFile::new().map_err(native::error)?;
        let file = tokio::fs::File::from_std(temp.reopen().map_err(native::error)?);
        Ok(Box::new(Upload {
            publisher: self.clone(),
            target: path.clone(),
            temp: Some(temp),
            file: Arc::new(Mutex::new(file)),
            length: 0,
            attributes: opts.attributes,
            finished: false,
        }))
    }
    async fn publish(
        &self,
        target: &Path,
        body: reqwest::Body,
        length: u64,
        attributes: &Attributes,
        create: bool,
    ) -> object_store::Result<PutResult> {
        storage::validate_key(target.as_ref(), false)
            .map_err(|e| native::error(std::io::Error::other(e.to_string())))?;
        if is_staging(target.as_ref()) {
            return Err(object_store::Error::NotSupported {
                source: std::io::Error::other("reserved WebDAV staging filename").into(),
            });
        }
        let parent = target.as_ref().rsplit_once('/').map_or("", |(p, _)| p);
        self.create_parents_raw(target).await?;
        let name = format!(".rustclone-upload-{}.partial", uuid::Uuid::new_v4());
        let stage = Path::parse(if parent.is_empty() {
            name
        } else {
            format!("{parent}/{name}")
        })?;
        let result = async {
            let mut put = self
                .client
                .put(self.url(&stage)?)
                .header(reqwest::header::CONTENT_LENGTH, length)
                .body(body);
            if let Some(value) = attributes.get(&Attribute::ContentType) {
                put = put.header(reqwest::header::CONTENT_TYPE, value.as_ref());
            }
            put.send()
                .await
                .map_err(native::error)?
                .error_for_status()
                .map_err(native::error)?;
            let response = self
                .client
                .request(
                    reqwest::Method::from_bytes(b"MOVE").unwrap(),
                    self.url(&stage)?,
                )
                .header("Destination", self.url(target)?.as_str())
                .header("Overwrite", if create { "F" } else { "T" })
                .send()
                .await
                .map_err(native::error)?;
            if create && response.status() == reqwest::StatusCode::PRECONDITION_FAILED {
                return Err(object_store::Error::AlreadyExists {
                    path: target.to_string(),
                    source: std::io::Error::other("WebDAV target exists").into(),
                });
            }
            response.error_for_status().map_err(native::error)?;
            let metadata = self.stat_raw(target).await?.0;
            Ok(PutResult {
                e_tag: metadata.e_tag,
                version: None,
                extensions: Default::default(),
            })
        }
        .await;
        if result.is_err() {
            let _ = self.delete_raw(&stage).await;
        }
        result
    }
}

struct Upload {
    publisher: Arc<Publisher>,
    target: Path,
    temp: Option<tempfile::NamedTempFile>,
    file: Arc<Mutex<tokio::fs::File>>,
    length: u64,
    attributes: Attributes,
    finished: bool,
}
impl fmt::Debug for Upload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebdavSpool")
            .field("target", &self.target)
            .field("length", &self.length)
            .finish_non_exhaustive()
    }
}
#[async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let offset = self.length;
        if self.finished {
            return futures::future::ready(Err(native::error(std::io::Error::other(
                "upload already finished",
            ))))
            .boxed();
        }
        let Some(length) = self.length.checked_add(data.content_length() as u64) else {
            return futures::future::ready(Err(native::error(std::io::Error::other(
                "upload length overflow",
            ))))
            .boxed();
        };
        self.length = length;
        let file = self.file.clone();
        async move {
            // Offsets are assigned synchronously, so concurrent part futures cannot reorder data.
            let mut file = file.lock().await;
            file.seek(std::io::SeekFrom::Start(offset))
                .await
                .map_err(native::error)?;
            for chunk in data {
                file.write_all(&chunk).await.map_err(native::error)?;
            }
            Ok(())
        }
        .boxed()
    }
    async fn complete(&mut self) -> object_store::Result<PutResult> {
        if self.finished {
            return Err(native::error(std::io::Error::other(
                "upload already finished",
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
            .ok_or_else(|| native::error(std::io::Error::other("upload has no spool")))?;
        let file = tokio::fs::File::open(temp.path())
            .await
            .map_err(native::error)?;
        let body = reqwest::Body::wrap_stream(ReaderStream::with_capacity(file, 64 * 1024));
        let result = self
            .publisher
            .publish(&self.target, body, self.length, &self.attributes, false)
            .await;
        drop(temp);
        result
    }
    async fn abort(&mut self) -> object_store::Result<()> {
        self.finished = true;
        self.temp.take();
        Ok(())
    }
}
