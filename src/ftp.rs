//! FTP/explicit FTPS adapter. Reads never create directories; writes publish with RNTO.
use crate::{
    native::{self, ServiceConfig},
    storage,
};
use anyhow::{Result, ensure};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, NaiveDateTime, Utc};
use futures::{
    FutureExt, StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use object_store::{path::Path, *};
use std::{fmt, future::Future, str::FromStr, sync::Arc, time::Duration};
use suppaftp::{
    FtpError, Status,
    tokio::{AsyncRustlsConnector, AsyncRustlsFtpStream},
    tokio_rustls::{
        TlsConnector,
        rustls::{ClientConfig, RootCertStore},
    },
    types::FileType,
};
use tokio::{
    io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
    sync::Mutex,
};

const IO_TIMEOUT: Duration = Duration::from_secs(60);

pub(crate) fn validate_path(path: &str) -> Result<()> {
    storage::validate_key(path, true)?;
    ensure!(
        !path.chars().any(char::is_control),
        "FTP paths cannot contain control characters"
    );
    Ok(())
}
fn invalid(message: impl Into<String>) -> object_store::Error {
    native::error(std::io::Error::other(message.into()))
}
fn unsupported(message: &str) -> object_store::Error {
    object_store::Error::NotSupported {
        source: std::io::Error::other(message.to_string()).into(),
    }
}
fn ftp_error(error: FtpError, path: &str) -> object_store::Error {
    if matches!(&error, FtpError::UnexpectedResponse(r) if r.status == Status::FileUnavailable) {
        object_store::Error::NotFound {
            path: path.into(),
            source: Box::new(error),
        }
    } else {
        native::error(error)
    }
}
fn missing_command(error: &object_store::Error) -> bool {
    matches!(error, object_store::Error::Generic { source, .. }
        if matches!(source.downcast_ref::<FtpError>(), Some(FtpError::UnexpectedResponse(response))
            if matches!(response.status, Status::BadCommand | Status::NotImplemented | Status::NotImplementedParameter)))
}
async fn command<T>(
    path: &str,
    future: impl Future<Output = suppaftp::FtpResult<T>>,
) -> object_store::Result<T> {
    tokio::time::timeout(IO_TIMEOUT, future)
        .await
        .map_err(native::error)?
        .map_err(|e| ftp_error(e, path))
}
async fn io<T>(future: impl Future<Output = std::io::Result<T>>) -> object_store::Result<T> {
    tokio::time::timeout(IO_TIMEOUT, future)
        .await
        .map_err(native::error)?
        .map_err(native::error)
}

#[derive(Clone)]
pub(crate) struct FtpStore {
    host: String,
    port: u16,
    secure: bool,
    username: String,
    password: String,
    root: String,
}
impl fmt::Debug for FtpStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FtpStore")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("secure", &self.secure)
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}
impl fmt::Display for FtpStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Rust native FTP {}:{}", self.host, self.port)
    }
}
impl FtpStore {
    pub(crate) async fn can_set_time(&self) -> Result<bool> {
        let mut client = self.connect().await?;
        match command("", client.feat()).await {
            Ok(features) => Ok(features.keys().any(|key| key.eq_ignore_ascii_case("MFMT"))
                && (features.keys().any(|key| key.eq_ignore_ascii_case("MDTM"))
                    || features.iter().any(|(key, value)| {
                        key.eq_ignore_ascii_case("MLST")
                            && value
                                .as_ref()
                                .is_some_and(|value| value.to_ascii_lowercase().contains("modify"))
                    }))),
            Err(e) if missing_command(&e) => Ok(false),
            Err(e) => Err(e.into()),
        }
    }
    pub(crate) async fn set_time(&self, key: &str, time: DateTime<Utc>) -> Result<bool> {
        let path = self.path(key)?;
        let mut client = self.connect().await?;
        let features = match command(&path, client.feat()).await {
            Ok(features) => features,
            Err(e) if missing_command(&e) => return Ok(false),
            Err(e) => return Err(e.into()),
        };
        if !features.keys().any(|key| key.eq_ignore_ascii_case("MFMT")) {
            return Ok(false);
        }
        command(
            &path,
            client.custom_command(
                format!("MFMT {} {path}", time.format("%Y%m%d%H%M%S")),
                &[Status::File],
            ),
        )
        .await?;
        Ok(true)
    }
    pub(crate) fn new(
        config: &ServiceConfig,
        root: &str,
        env: &impl Fn(&str) -> Result<String>,
    ) -> Result<Self> {
        let ServiceConfig::Ftp {
            username_env,
            password_env,
            ..
        } = config
        else {
            anyhow::bail!("not an FTP configuration")
        };
        let url = config.validate()?;
        let username = env(username_env)?;
        let password = env(password_env)?;
        ensure!(
            !username
                .chars()
                .chain(password.chars())
                .any(char::is_control),
            "FTP credentials cannot contain control characters"
        );
        let root = config.scope_root(root)?;
        validate_path(&root)?;
        Ok(Self {
            host: url.host_str().unwrap().trim_matches(['[', ']']).into(),
            port: url.port().unwrap_or(21),
            secure: url.scheme() == "ftps",
            username,
            password,
            root,
        })
    }
    fn path(&self, path: &str) -> object_store::Result<String> {
        validate_path(path).map_err(|e| invalid(e.to_string()))?;
        Ok(format!(
            "/{}",
            [self.root.as_str(), path]
                .into_iter()
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join("/")
        ))
    }
    async fn connect(&self) -> object_store::Result<AsyncRustlsFtpStream> {
        let mut client = tokio::time::timeout(
            Duration::from_secs(10),
            AsyncRustlsFtpStream::connect((self.host.as_str(), self.port)),
        )
        .await
        .map_err(native::error)?
        .map_err(native::error)?;
        // Ignore PASV's advertised address and use the authenticated control peer.
        client.set_passive_nat_workaround(true);
        if self.secure {
            let mut roots = RootCertStore::empty();
            for certificate in rustls_native_certs::load_native_certs().certs {
                roots.add(certificate).map_err(native::error)?;
            }
            // Other HTTP adapters enable a different provider. Select ours per
            // configuration instead of mutating Rustls's process-wide default.
            let config = ClientConfig::builder_with_provider(Arc::new(
                suppaftp::tokio_rustls::rustls::crypto::ring::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .map_err(native::error)?
            .with_root_certificates(roots)
            .with_no_client_auth();
            client = command(
                "TLS",
                client.into_secure(
                    AsyncRustlsConnector::from(TlsConnector::from(Arc::new(config))),
                    &self.host,
                ),
            )
            .await?;
        }
        command("login", client.login(&self.username, &self.password)).await?;
        command("binary mode", client.transfer_type(FileType::Binary)).await?;
        Ok(client)
    }
    async fn stat(
        client: &mut AsyncRustlsFtpStream,
        absolute: &str,
        location: &Path,
    ) -> object_store::Result<Entry> {
        let line = match command(absolute, client.mlst(Some(absolute))).await {
            Ok(line) => line,
            Err(error) if missing_command(&error) => {
                let (parent, name) = absolute.rsplit_once('/').unwrap();
                command(
                    absolute,
                    client.cwd(if parent.is_empty() { "/" } else { parent }),
                )
                .await?;
                let lines = command(absolute, client.list(None)).await?;
                for line in lines {
                    let file = suppaftp::list::File::from_str(&line).map_err(native::error)?;
                    if file.name() == name {
                        let mut entry = legacy_entry(client, file, absolute).await?;
                        entry.name = location.to_string();
                        return Ok(entry);
                    }
                }
                return Err(object_store::Error::NotFound {
                    path: location.to_string(),
                    source: std::io::Error::other("FTP file not found in parent listing").into(),
                });
            }
            Err(error) => return Err(error),
        };
        let mut entry = parse_entry(&line)?
            .ok_or_else(|| invalid("MLST returned a parent/current directory fact"))?;
        entry.name = location.to_string();
        Ok(entry)
    }
    async fn directories(
        &self,
        prefix: Option<&Path>,
        recursive: bool,
    ) -> object_store::Result<ListResult> {
        let mut client = self.connect().await?;
        let first = prefix.map_or("", Path::as_ref).to_string();
        let mut pending = vec![first];
        let mut result = ListResult {
            objects: vec![],
            common_prefixes: vec![],
            extensions: Default::default(),
        };
        while let Some(relative) = pending.pop() {
            let absolute = self.path(&relative)?;
            // CWD confirms existence and fails closed even if MLSD returns an empty list.
            command(&absolute, client.cwd(&absolute)).await?;
            let entries = match command(&absolute, client.mlsd(None)).await {
                Ok(lines) => lines
                    .into_iter()
                    .filter_map(|line| parse_entry(&line).transpose())
                    .collect::<object_store::Result<Vec<_>>>()?,
                Err(error) if missing_command(&error) => {
                    let mut entries = vec![];
                    for line in command(&absolute, client.list(None)).await? {
                        let file = suppaftp::list::File::from_str(&line).map_err(native::error)?;
                        let path = format!("{}/{}", absolute.trim_end_matches('/'), file.name());
                        entries.push(legacy_entry(&mut client, file, &path).await?);
                    }
                    entries
                }
                Err(error) => return Err(error),
            };
            for entry in entries {
                if entry.name.contains('/') {
                    return Err(invalid("MLSD returned a nested name"));
                }
                validate_path(&entry.name).map_err(|e| invalid(e.to_string()))?;
                if crate::webdav::is_staging(&entry.name) {
                    continue;
                }
                let key = Path::parse(if relative.is_empty() {
                    entry.name.clone()
                } else {
                    format!("{relative}/{}", entry.name)
                })?;
                if entry.directory {
                    if recursive {
                        pending.push(key.to_string());
                    } else {
                        result.common_prefixes.push(key);
                    }
                } else {
                    result.objects.push(entry.meta(key));
                }
            }
        }
        result.objects.sort_by(|a, b| a.location.cmp(&b.location));
        result.common_prefixes.sort();
        Ok(result)
    }
    async fn create_parents(
        client: &mut AsyncRustlsFtpStream,
        target: &str,
    ) -> object_store::Result<()> {
        let parent = target.rsplit_once('/').map_or("", |(p, _)| p);
        let mut current = String::new();
        for part in parent.split('/').filter(|s| !s.is_empty()) {
            current.push('/');
            current.push_str(part);
            if let Err(error) = command(&current, client.mkdir(&current)).await {
                // MKD can fail for an existing directory or a permissions error.
                // A successful CWD is required before accepting that result.
                if command(&current, client.cwd(&current)).await.is_err() {
                    return Err(error);
                }
            }
        }
        Ok(())
    }
    async fn publish(
        &self,
        target: &Path,
        payload: impl tokio::io::AsyncRead + Unpin,
    ) -> object_store::Result<PutResult> {
        if crate::webdav::is_staging(target.as_ref()) {
            return Err(unsupported("reserved FTP staging filename"));
        }
        let absolute = self.path(target.as_ref())?;
        let parent = absolute.rsplit_once('/').map_or("", |(p, _)| p);
        let stage = format!(
            "{parent}/.rustclone-upload-{}.partial",
            uuid::Uuid::new_v4()
        );
        let mut client = self.connect().await?;
        Self::create_parents(&mut client, &absolute).await?;
        let result = async {
            let mut data = command(&stage, client.put_with_stream(&stage)).await?;
            let mut payload = payload;
            let mut buffer = vec![0u8; 64 * 1024];
            loop {
                let n = io(payload.read(&mut buffer)).await?;
                if n == 0 {
                    break;
                }
                io(data.write_all(&buffer[..n])).await?;
            }
            io(data.flush()).await?;
            if self.secure {
                // Complete the TLS close exchange before dropping the socket.
                // Dropping it with unread TLS records can reset the connection
                // and discard buffered server-side upload data.
                io(data.shutdown()).await?;
                let mut reply = [0u8; 1];
                if io(data.read(&mut reply)).await? != 0 {
                    return Err(invalid(
                        "unexpected application data on FTPS upload channel",
                    ));
                }
            }
            command(&stage, client.finalize_put_stream(data)).await?;
            command(&absolute, client.rename(&stage, &absolute)).await?;
            Ok(PutResult {
                e_tag: None,
                version: None,
                extensions: Default::default(),
            })
        }
        .await;
        if result.is_err() {
            // A failed data channel can desynchronize control replies. Clean up
            // through a fresh authenticated connection, never delete the target.
            if let Ok(mut cleanup) = self.connect().await {
                let _ = command(&stage, cleanup.rm(&stage)).await;
            }
        }
        result
    }
    fn attributes(attributes: &Attributes) -> object_store::Result<()> {
        if attributes.iter().next().is_some() {
            return Err(unsupported("FTP object attributes are not supported"));
        }
        Ok(())
    }
}

async fn legacy_entry(
    client: &mut AsyncRustlsFtpStream,
    file: suppaftp::list::File,
    path: &str,
) -> object_store::Result<Entry> {
    if !file.is_file() && !file.is_directory() {
        return Err(unsupported(
            "unsupported FTP LIST entry type (including symlinks)",
        ));
    }
    // LIST dates are ambiguous about timezone and often omit seconds/year.
    // Fetch UTC MDTM for files so snapshots agree between planning and reading.
    let modified = if file.is_file() {
        command(path, client.mdtm(path)).await?.and_utc()
    } else {
        DateTime::default()
    };
    Ok(Entry {
        name: file.name().into(),
        directory: file.is_directory(),
        size: file.size() as u64,
        modified,
    })
}

struct Entry {
    name: String,
    directory: bool,
    size: u64,
    modified: DateTime<Utc>,
}
impl Entry {
    fn meta(&self, location: Path) -> ObjectMeta {
        ObjectMeta {
            location,
            size: self.size,
            last_modified: self.modified,
            e_tag: None,
            version: None,
        }
    }
}
fn parse_entry(line: &str) -> object_store::Result<Option<Entry>> {
    let (facts, name) = line
        .trim_start()
        .split_once(' ')
        .ok_or_else(|| invalid("invalid MLSD/MLST entry"))?;
    let mut kind = None;
    let mut size = None;
    let mut modified = None;
    for fact in facts.split(';').filter(|s| !s.is_empty()) {
        let (key, value) = fact
            .split_once('=')
            .ok_or_else(|| invalid("invalid FTP fact"))?;
        match key.to_ascii_lowercase().as_str() {
            "type" => kind = Some(value.to_ascii_lowercase()),
            "size" => size = Some(value.parse::<u64>().map_err(native::error)?),
            "modify" => {
                modified = Some(
                    NaiveDateTime::parse_from_str(value, "%Y%m%d%H%M%S%.f")
                        .map_err(native::error)?
                        .and_utc(),
                )
            }
            _ => (),
        }
    }
    let directory = match kind.as_deref() {
        Some("cdir" | "pdir") => return Ok(None),
        Some("dir") => true,
        Some("file") => false,
        _ => {
            return Err(unsupported(
                "unsupported FTP entry type (including symlinks)",
            ));
        }
    };
    let (size, modified) = if directory {
        (0, modified.unwrap_or_default())
    } else {
        (
            size.ok_or_else(|| invalid("FTP file lacks a size fact"))?,
            modified.ok_or_else(|| invalid("FTP file lacks a UTC modify fact"))?,
        )
    };
    Ok(Some(Entry {
        name: name.into(),
        directory,
        size,
        modified,
    }))
}

#[async_trait]
impl ObjectStore for FtpStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        Self::attributes(&opts.attributes)?;
        if !opts.tags.is_empty() || opts.mode != PutMode::Overwrite {
            return Err(unsupported(
                "FTP conditional writes and tags are not supported",
            ));
        }
        let reader = tokio_util::io::StreamReader::new(stream::iter(
            payload.into_iter().map(Ok::<_, std::io::Error>),
        ));
        self.publish(path, reader).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Self::attributes(&opts.attributes)?;
        if !opts.tags.is_empty() {
            return Err(unsupported("FTP tags are not supported"));
        }
        self.path(path.as_ref())?;
        let temp = tempfile::NamedTempFile::new().map_err(native::error)?;
        let file = Arc::new(Mutex::new(tokio::fs::File::from_std(
            temp.reopen().map_err(native::error)?,
        )));
        Ok(Box::new(Upload {
            store: self.clone(),
            target: path.clone(),
            temp: Some(temp),
            file,
            length: 0,
            finished: false,
        }))
    }
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
        if opts.version.is_some() {
            return Err(unsupported("FTP version reads are not supported"));
        }
        let absolute = self.path(path.as_ref())?;
        let mut client = self.connect().await?;
        let entry = Self::stat(&mut client, &absolute, path).await?;
        if entry.directory {
            return Err(object_store::Error::NotFound {
                path: path.to_string(),
                source: std::io::Error::other("path is a directory").into(),
            });
        }
        let meta = entry.meta(path.clone());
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
            if range.start != 0 {
                command(
                    &absolute,
                    client.resume_transfer(usize::try_from(range.start).map_err(native::error)?),
                )
                .await?;
            }
            let data = command(&absolute, client.retr_as_stream(&absolute)).await?;
            let remaining = range.end - range.start;
            let to_eof = range.end == meta.size;
            let output = stream::try_unfold(
                (client, data, remaining),
                move |(mut client, mut data, remaining)| async move {
                    if remaining == 0 {
                        if to_eof {
                            command("RETR completion", client.finalize_retr_stream(data)).await?;
                        }
                        return Ok(None);
                    }
                    let mut bytes = vec![0u8; remaining.min(64 * 1024) as usize];
                    let n = io(data.read(&mut bytes)).await?;
                    if n == 0 {
                        return Err(invalid("FTP data stream ended before expected size"));
                    }
                    bytes.truncate(n);
                    Ok(Some((
                        Bytes::from(bytes),
                        (client, data, remaining - n as u64),
                    )))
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
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        let store = self.clone();
        let prefix = prefix.cloned();
        async move {
            Ok::<_, object_store::Error>(stream::iter(
                store
                    .directories(prefix.as_ref(), true)
                    .await?
                    .objects
                    .into_iter()
                    .map(Ok),
            ))
        }
        .into_stream()
        .try_flatten()
        .boxed()
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.directories(prefix, false).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let store = self.clone();
        paths
            .map(move |path| {
                let store = store.clone();
                async move {
                    let path = path?;
                    let absolute = store.path(path.as_ref())?;
                    let mut client = store.connect().await?;
                    match Self::stat(&mut client, &absolute, &path).await {
                        Err(object_store::Error::NotFound { .. }) => return Ok(path),
                        Err(error) => return Err(error),
                        Ok(entry) if entry.directory => {
                            return Err(unsupported(
                                "FTP object deletion does not remove directories",
                            ));
                        }
                        Ok(_) => (),
                    }
                    // A known object cannot be treated as successfully deleted after a 550.
                    command(&absolute, client.rm(&absolute))
                        .await
                        .map_err(|e| invalid(format!("FTP deletion failed: {e}")))?;
                    Ok(path)
                }
            })
            .buffered(8)
            .boxed()
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        Err(unsupported("FTP server-side copying is not supported"))
    }
}

struct Upload {
    store: FtpStore,
    target: Path,
    temp: Option<tempfile::NamedTempFile>,
    file: Arc<Mutex<tokio::fs::File>>,
    length: u64,
    finished: bool,
}
impl fmt::Debug for Upload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FtpUpload")
            .field("target", &self.target)
            .field("length", &self.length)
            .finish_non_exhaustive()
    }
}
#[async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        if self.finished {
            return futures::future::ready(Err(invalid("upload already finished"))).boxed();
        }
        let offset = self.length;
        let Some(length) = self.length.checked_add(data.content_length() as u64) else {
            return futures::future::ready(Err(invalid("upload length overflow"))).boxed();
        };
        self.length = length;
        let file = self.file.clone();
        async move {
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
            return Err(invalid("upload already finished"));
        }
        self.finished = true;
        {
            let mut file = self.file.lock().await;
            file.flush().await.map_err(native::error)?;
            file.sync_all().await.map_err(native::error)?;
        }
        let temp = self.temp.take().ok_or_else(|| invalid("no FTP spool"))?;
        let file = tokio::fs::File::open(temp.path())
            .await
            .map_err(native::error)?;
        let result = self.store.publish(&self.target, file).await;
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
    fn facts_preserve_names_and_reject_unsafe_or_unknown_entries() {
        let e = parse_entry("type=file;size=4;modify=20261121123456.123; name [1] %2F ")
            .unwrap()
            .unwrap();
        assert_eq!(e.name, "name [1] %2F ");
        assert_eq!(e.modified.timestamp_subsec_millis(), 123);
        assert!(parse_entry("type=cdir; .").unwrap().is_none());
        assert!(parse_entry("type=OS.unix=slink;size=4;modify=20261121123456; link").is_err());
        assert!(parse_entry("type=file;size=4; no-date").is_err());
        assert!(validate_path("x\r\nDELE other").is_err());
        assert!(validate_path("x/../other").is_err());
    }
}
