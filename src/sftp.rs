//! Rust SSH/SFTP v3 adapter. Host keys are verified before authentication.
//! Uploads spool locally, write an exclusive remote staging file, then rename.
use crate::{
    native::{self, ServiceConfig},
    storage,
};
use anyhow::{Context, Result, ensure};
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::{
    FutureExt, StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use object_store::{path::Path, *};
use russh::{
    client,
    keys::{self, PrivateKey, PrivateKeyWithHashAlg, PublicKey, PublicKeyOrCertificate},
};
use russh_sftp::{
    client::{RawSftpSession, error::Error as SftpError},
    protocol::{FileAttributes, OpenFlags, Packet, StatusCode},
};
use std::{fmt, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWriteExt},
    sync::Mutex,
};
const TIMEOUT: Duration = Duration::from_secs(60);
fn invalid(message: impl Into<String>) -> object_store::Error {
    native::error(std::io::Error::other(message.into()))
}
fn unsupported(message: &str) -> object_store::Error {
    object_store::Error::NotSupported {
        source: std::io::Error::other(message.to_string()).into(),
    }
}
fn protocol(error: SftpError, path: &str) -> object_store::Error {
    if matches!(&error,SftpError::Status(status) if status.status_code==StatusCode::NoSuchFile) {
        object_store::Error::NotFound {
            path: path.into(),
            source: Box::new(error),
        }
    } else {
        native::error(error)
    }
}
fn attrs_type(attrs: &FileAttributes) -> object_store::Result<bool> {
    match attrs.file_type() {
        russh_sftp::protocol::FileType::Dir => Ok(true),
        russh_sftp::protocol::FileType::File => Ok(false),
        _ => Err(unsupported(
            "SFTP symlinks and special or unknown file types are unsupported",
        )),
    }
}
fn metadata(attrs: &FileAttributes, path: Path) -> object_store::Result<ObjectMeta> {
    let directory = attrs_type(attrs)?;
    Ok(ObjectMeta {
        location: path,
        size: if directory {
            0
        } else {
            attrs.size.ok_or_else(|| invalid("SFTP file has no size"))?
        },
        last_modified: DateTime::<Utc>::from_timestamp(
            attrs
                .mtime
                .ok_or_else(|| invalid("SFTP entry has no modification time"))? as i64,
            0,
        )
        .ok_or_else(|| invalid("invalid SFTP modification time"))?,
        e_tag: None,
        version: None,
    })
}
struct HostCheck {
    trusted: Arc<Vec<PublicKey>>,
}
impl client::Handler for HostCheck {
    type Error = anyhow::Error;
    async fn check_server_key(&mut self, key: &PublicKeyOrCertificate) -> Result<bool> {
        Ok(key.certificate().is_none()
            && self
                .trusted
                .iter()
                .any(|known| known.key_data() == key.public_key().key_data()))
    }
}
struct Ssh(Option<client::Handle<HostCheck>>);
impl Drop for Ssh {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            tokio::spawn(async move {
                let _ = tokio::time::timeout(
                    Duration::from_secs(5),
                    handle.disconnect(russh::Disconnect::ByApplication, "", ""),
                )
                .await;
            });
        }
    }
}
struct Connection {
    _ssh: Ssh,
    sftp: RawSftpSession,
    posix_rename: bool,
    read_size: u32,
    write_size: usize,
}
impl Connection {
    async fn stat(&self, path: &str) -> object_store::Result<FileAttributes> {
        self.sftp
            .lstat(path)
            .await
            .map(|a| a.attrs)
            .map_err(|e| protocol(e, path))
    }
    async fn checked(&self, path: &str, missing: bool) -> object_store::Result<()> {
        let mut current = if path.starts_with('/') {
            String::from("/")
        } else {
            String::new()
        };
        for part in path.split('/').filter(|s| !s.is_empty() && *s != ".") {
            if !current.is_empty() && !current.ends_with('/') {
                current.push('/');
            }
            current.push_str(part);
            match self.stat(&current).await {
                Ok(a) => {
                    attrs_type(&a)?;
                }
                Err(object_store::Error::NotFound { .. }) if missing => return Ok(()),
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
    async fn parents(&self, path: &str) -> object_store::Result<()> {
        let parent = path.rsplit_once('/').map_or("", |(p, _)| p);
        let mut current = if parent.starts_with('/') {
            String::from("/")
        } else {
            String::new()
        };
        for part in parent.split('/').filter(|s| !s.is_empty() && *s != ".") {
            if !current.is_empty() && !current.ends_with('/') {
                current.push('/');
            }
            current.push_str(part);
            match self.stat(&current).await {
                Ok(a) => {
                    if !attrs_type(&a)? {
                        return Err(invalid("SFTP parent is not a directory"));
                    }
                }
                Err(object_store::Error::NotFound { .. }) => {
                    if let Err(error) = self.sftp.mkdir(&current, FileAttributes::empty()).await
                        && !self
                            .stat(&current)
                            .await
                            .and_then(|a| attrs_type(&a))
                            .unwrap_or(false)
                    {
                        return Err(protocol(error, &current));
                    }
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}
#[derive(Clone)]
pub(crate) struct SftpStore {
    host: String,
    port: u16,
    username: String,
    password: Option<String>,
    key: Option<Arc<PrivateKey>>,
    trusted: Arc<Vec<PublicKey>>,
    root: String,
    home_relative: bool,
}
impl fmt::Debug for SftpStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SftpStore")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}
impl fmt::Display for SftpStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Rust native SFTP {}:{}", self.host, self.port)
    }
}
impl SftpStore {
    pub(crate) async fn set_time(&self, key: &str, time: DateTime<Utc>) -> Result<()> {
        let connection = self.connect().await?;
        let path = self.path(key)?;
        let mut attributes = connection.sftp.stat(&path).await?.attrs;
        let seconds = u32::try_from(time.timestamp())
            .context("SFTP modification time exceeds protocol range")?;
        let access = attributes.atime.unwrap_or(seconds);
        attributes = FileAttributes::empty();
        attributes.atime = Some(access);
        attributes.mtime = Some(seconds);
        connection.sftp.setstat(path, attributes).await?;
        Ok(())
    }
    pub(crate) fn new(
        config: &ServiceConfig,
        root: &str,
        env: &impl Fn(&str) -> Result<String>,
    ) -> Result<Self> {
        let ServiceConfig::Sftp {
            username_env,
            password_env,
            private_key_file,
            private_key_env,
            key_passphrase_env,
            known_hosts_file,
            host_keys,
            home_relative,
            ..
        } = config
        else {
            anyhow::bail!("not an SFTP configuration")
        };
        let url = config.validate()?;
        let host = url.host_str().unwrap().trim_matches(['[', ']']).to_string();
        let port = url.port().unwrap_or(22);
        let username = env(username_env)?;
        ensure!(
            !username.is_empty() && !username.contains('\0'),
            "invalid SFTP username"
        );
        let password = password_env.as_ref().map(|n| env(n)).transpose()?;
        let passphrase = key_passphrase_env.as_ref().map(|n| env(n)).transpose()?;
        let key_text = if let Some(name) = private_key_env {
            Some(env(name)?)
        } else if let Some(path) = private_key_file {
            Some(std::fs::read_to_string(path).context("read SFTP private key file")?)
        } else {
            None
        };
        let key = key_text
            .map(|text| {
                keys::decode_secret_key(&text, passphrase.as_deref())
                    .map(Arc::new)
                    .map_err(|_| {
                        anyhow::anyhow!("cannot decode SFTP private key with supplied passphrase")
                    })
            })
            .transpose()?;
        let trusted = if let Some(path) = known_hosts_file {
            let contents = std::fs::read_to_string(path).context("read SFTP known_hosts_file")?;
            ensure!(
                !contents.lines().any(|l| l.trim_start().starts_with('@')),
                "known_hosts markers (including revoked keys and certificate authorities) are not yet supported; use a dedicated host-key file"
            );
            keys::known_hosts::known_host_keys_path(&host, port, path)?
                .into_iter()
                .map(|(_, key)| key)
                .collect::<Vec<_>>()
        } else {
            host_keys
                .iter()
                .map(|key| {
                    PublicKey::from_openssh(key)
                        .map_err(|_| anyhow::anyhow!("invalid pinned SFTP host key"))
                })
                .collect::<Result<Vec<_>>>()?
        };
        ensure!(
            !trusted.is_empty(),
            "no trusted SFTP host key for this host and port"
        );
        let root = config.scope_root(root)?;
        storage::validate_key(&root, true)?;
        Ok(Self {
            host,
            port,
            username,
            password,
            key,
            trusted: Arc::new(trusted),
            root,
            home_relative: *home_relative,
        })
    }
    fn path(&self, path: &str) -> object_store::Result<String> {
        storage::validate_key(path, true).map_err(|e| invalid(e.to_string()))?;
        let joined = [self.root.as_str(), path]
            .into_iter()
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join("/");
        Ok(if self.home_relative {
            if joined.is_empty() {
                ".".into()
            } else {
                joined
            }
        } else {
            format!("/{joined}")
        })
    }
    async fn connect(&self) -> object_store::Result<Connection> {
        let future = async {
            let config = client::Config {
                keepalive_interval: Some(Duration::from_secs(15)),
                keepalive_max: 3,
                ..Default::default()
            };
            let handle = client::connect(
                Arc::new(config),
                (self.host.as_str(), self.port),
                HostCheck {
                    trusted: self.trusted.clone(),
                },
            )
            .await?;
            let mut ssh = Ssh(Some(handle));
            let handle = ssh.0.as_mut().unwrap();
            let mut authenticated = false;
            if let Some(key) = &self.key {
                let hash = handle.best_supported_rsa_hash().await?.flatten();
                authenticated = handle
                    .authenticate_publickey(
                        &self.username,
                        PrivateKeyWithHashAlg::new(key.clone(), hash),
                    )
                    .await?
                    .success();
            }
            if !authenticated && let Some(password) = &self.password {
                authenticated = handle
                    .authenticate_password(&self.username, password)
                    .await?
                    .success();
            }
            ensure!(authenticated, "SFTP authentication rejected");
            let channel = handle.channel_open_session().await?;
            channel.request_subsystem(true, "sftp").await?;
            let mut sftp = RawSftpSession::new_with_config(
                channel.into_stream(),
                russh_sftp::client::Config {
                    request_timeout_secs: 60,
                    ..Default::default()
                },
            );
            let version = sftp.init().await?;
            ensure!(version.version == 3, "unsupported SFTP protocol version");
            let posix_rename = version
                .extensions
                .get("posix-rename@openssh.com")
                .is_some_and(|v| v == "1");
            let mut read_size = 32768;
            let mut write_size = 32768;
            if version
                .extensions
                .get("limits@openssh.com")
                .is_some_and(|v| v == "1")
            {
                let limits = sftp.limits().await?;
                let packet = if limits.max_packet_len == 0 {
                    32768
                } else {
                    ensure!(limits.max_packet_len > 256, "SFTP packet limit too small");
                    (limits.max_packet_len - 256).min(32768)
                };
                read_size = if limits.max_read_len == 0 {
                    packet
                } else {
                    limits.max_read_len.min(packet)
                } as u32;
                write_size = if limits.max_write_len == 0 {
                    packet
                } else {
                    limits.max_write_len.min(packet)
                } as usize;
                sftp.set_limits(limits.into());
            }
            Ok::<_, anyhow::Error>(Connection {
                _ssh: ssh,
                sftp,
                posix_rename,
                read_size,
                write_size,
            })
        };
        tokio::time::timeout(Duration::from_secs(30), future)
            .await
            .map_err(native::error)?
            .map_err(|e| invalid(format!("SFTP connection failed: {e}")))
    }
    /// Resolve existing ancestors without creating anything. Durable tasks use
    /// absolute server paths so home-relative aliases cannot evade reservations.
    pub(crate) async fn physical_root(&self, allow_missing: bool) -> Result<String> {
        let conn = self.connect().await?;
        let mut path = self.path("")?;
        conn.checked(&path, allow_missing).await?;
        let mut suffix = vec![];
        loop {
            match conn.stat(&path).await {
                Ok(a) => {
                    ensure!(attrs_type(&a)?, "SFTP endpoint root is not a directory");
                    break;
                }
                Err(object_store::Error::NotFound { .. }) if allow_missing => {
                    let (parent, name) = path.rsplit_once('/').unwrap_or((".", path.as_str()));
                    ensure!(!name.is_empty() && name != ".", "invalid missing SFTP root");
                    suffix.push(name.to_string());
                    path = if parent.is_empty() {
                        "/".into()
                    } else {
                        parent.into()
                    };
                }
                Err(e) => return Err(e.into()),
            }
        }
        let reply = conn.sftp.realpath(&path).await?;
        let canonical = &reply
            .files
            .first()
            .context("SFTP realpath returned no path")?
            .filename;
        ensure!(
            canonical.starts_with('/'),
            "SFTP realpath must return an absolute path"
        );
        storage::validate_key(canonical.trim_matches('/'), true)?;
        let mut root = canonical.trim_matches('/').to_string();
        for part in suffix.into_iter().rev() {
            if !root.is_empty() {
                root.push('/');
            }
            root.push_str(&part);
        }
        Ok(root)
    }
    async fn directories(
        &self,
        prefix: Option<&Path>,
        recursive: bool,
    ) -> object_store::Result<ListResult> {
        let conn = self.connect().await?;
        let first = prefix.map_or("", Path::as_ref).to_string();
        let mut pending = vec![first];
        let mut result = ListResult {
            objects: vec![],
            common_prefixes: vec![],
            extensions: Default::default(),
        };
        while let Some(relative) = pending.pop() {
            let absolute = self.path(&relative)?;
            conn.checked(&absolute, false).await?;
            if !attrs_type(&conn.stat(&absolute).await?)? {
                return Err(invalid("SFTP source is not a directory"));
            }
            let handle = conn
                .sftp
                .opendir(&absolute)
                .await
                .map_err(|e| protocol(e, &absolute))?
                .handle;
            loop {
                let entries = match conn.sftp.readdir(&handle).await {
                    Ok(reply) => reply.files,
                    Err(SftpError::Status(s)) if s.status_code == StatusCode::Eof => break,
                    Err(e) => return Err(protocol(e, &absolute)),
                };
                for entry in entries {
                    if matches!(entry.filename.as_str(), "." | "..") {
                        continue;
                    }
                    storage::validate_key(&entry.filename, false)
                        .map_err(|e| invalid(e.to_string()))?;
                    if entry.filename.contains('/') {
                        return Err(invalid("SFTP returned a nested directory entry"));
                    }
                    if crate::webdav::is_staging(&entry.filename) {
                        continue;
                    }
                    let key = Path::parse(if relative.is_empty() {
                        entry.filename
                    } else {
                        format!("{relative}/{}", entry.filename)
                    })?;
                    if attrs_type(&entry.attrs)? {
                        if recursive {
                            pending.push(key.to_string());
                        } else {
                            result.common_prefixes.push(key);
                        }
                    } else {
                        result.objects.push(metadata(&entry.attrs, key)?);
                    }
                }
            }
            conn.sftp.close(handle).await.map_err(native::error)?;
        }
        result.objects.sort_by(|a, b| a.location.cmp(&b.location));
        result.common_prefixes.sort();
        Ok(result)
    }
    async fn publish(
        &self,
        target: &Path,
        mut reader: impl AsyncRead + Unpin,
    ) -> object_store::Result<PutResult> {
        if crate::webdav::is_staging(target.as_ref()) {
            return Err(unsupported("reserved SFTP staging filename"));
        }
        let absolute = self.path(target.as_ref())?;
        let parent = absolute
            .rsplit_once('/')
            .map_or(".", |(p, _)| if p.is_empty() { "/" } else { p });
        let stage = format!(
            "{}/.rustclone-upload-{}.partial",
            parent.trim_end_matches('/'),
            uuid::Uuid::new_v4()
        );
        let conn = self.connect().await?;
        conn.parents(&absolute).await?;
        conn.checked(&absolute, true).await?;
        let result = async {
            let handle = conn
                .sftp
                .open(
                    &stage,
                    OpenFlags::WRITE | OpenFlags::CREATE | OpenFlags::EXCLUDE,
                    FileAttributes {
                        permissions: Some(0o600),
                        ..Default::default()
                    },
                )
                .await
                .map_err(|e| protocol(e, &stage))?
                .handle;
            let mut offset = 0u64;
            let mut buffer = vec![0u8; conn.write_size];
            loop {
                let n = tokio::time::timeout(TIMEOUT, reader.read(&mut buffer))
                    .await
                    .map_err(native::error)?
                    .map_err(native::error)?;
                if n == 0 {
                    break;
                }
                conn.sftp
                    .write(&handle, offset, buffer[..n].to_vec())
                    .await
                    .map_err(|e| protocol(e, &stage))?;
                offset = offset
                    .checked_add(n as u64)
                    .ok_or_else(|| invalid("SFTP upload size overflow"))?;
            }
            conn.sftp
                .close(handle)
                .await
                .map_err(|e| protocol(e, &stage))?;
            conn.checked(&absolute, true).await?;
            if conn.posix_rename {
                let mut data = Vec::new();
                for path in [&stage, &absolute] {
                    let bytes = path.as_bytes();
                    data.extend_from_slice(
                        &(u32::try_from(bytes.len()).map_err(native::error)?).to_be_bytes(),
                    );
                    data.extend_from_slice(bytes);
                }
                match conn
                    .sftp
                    .extended("posix-rename@openssh.com", data)
                    .await
                    .map_err(|e| protocol(e, &absolute))?
                {
                    Packet::Status(s) if s.status_code == StatusCode::Ok => {}
                    Packet::Status(s) => return Err(protocol(s.into(), &absolute)),
                    _ => return Err(invalid("invalid SFTP rename extension response")),
                }
            } else {
                conn.sftp
                    .rename(&stage, &absolute)
                    .await
                    .map_err(|e| protocol(e, &absolute))?;
            }
            Ok(PutResult {
                e_tag: None,
                version: None,
                extensions: Default::default(),
            })
        }
        .await;
        if result.is_err()
            && let Ok(cleanup) = self.connect().await
        {
            let _ = cleanup.sftp.remove(&stage).await;
        }
        result
    }
    fn attributes(attributes: &Attributes) -> object_store::Result<()> {
        if attributes.iter().next().is_some() {
            Err(unsupported("SFTP object attributes are unsupported"))
        } else {
            Ok(())
        }
    }
}
#[async_trait]
impl ObjectStore for SftpStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        Self::attributes(&opts.attributes)?;
        if !opts.tags.is_empty() || opts.mode != PutMode::Overwrite {
            return Err(unsupported(
                "SFTP conditional writes and tags are unsupported",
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
            return Err(unsupported("SFTP tags are unsupported"));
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
            return Err(unsupported("SFTP object versions are unsupported"));
        }
        let absolute = self.path(path.as_ref())?;
        let conn = self.connect().await?;
        conn.checked(&absolute, false).await?;
        let attrs = conn.stat(&absolute).await?;
        if attrs_type(&attrs)? {
            return Err(object_store::Error::NotFound {
                path: path.to_string(),
                source: std::io::Error::other("SFTP path is a directory").into(),
            });
        }
        let meta = metadata(&attrs, path.clone())?;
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
            let handle = conn
                .sftp
                .open(&absolute, OpenFlags::READ, FileAttributes::empty())
                .await
                .map_err(|e| protocol(e, &absolute))?
                .handle;
            let by_handle = conn
                .sftp
                .fstat(&handle)
                .await
                .map_err(|e| protocol(e, &absolute))?
                .attrs;
            if metadata(&by_handle, path.clone())?.size != meta.size
                || by_handle.mtime != attrs.mtime
            {
                return Err(invalid("SFTP source changed while opening"));
            }
            let end = range.end;
            let output = stream::try_unfold(
                (conn, handle, range.start, absolute),
                move |(conn, handle, offset, path)| async move {
                    if offset == end {
                        conn.sftp
                            .close(handle)
                            .await
                            .map_err(|e| protocol(e, &path))?;
                        return Ok(None);
                    }
                    let length = (end - offset).min(conn.read_size as u64) as u32;
                    let data = conn
                        .sftp
                        .read(&handle, offset, length)
                        .await
                        .map_err(|e| protocol(e, &path))?
                        .data;
                    if data.is_empty() || data.len() > length as usize {
                        return Err(invalid("SFTP read length differs from requested snapshot"));
                    }
                    let next = offset + data.len() as u64;
                    Ok(Some((Bytes::from(data), (conn, handle, next, path))))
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
                    let conn = store.connect().await?;
                    match conn.checked(&absolute, false).await {
                        Err(object_store::Error::NotFound { .. }) => return Ok(path),
                        Err(e) => return Err(e),
                        Ok(()) => {}
                    }
                    if attrs_type(&conn.stat(&absolute).await?)? {
                        return Err(unsupported(
                            "SFTP object deletion does not remove directories",
                        ));
                    }
                    conn.sftp
                        .remove(&absolute)
                        .await
                        .map_err(|e| protocol(e, &absolute))?;
                    Ok(path)
                }
            })
            .buffered(8)
            .boxed()
    }
    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> object_store::Result<()> {
        Err(unsupported("SFTP server-side copying is unsupported"))
    }
}
struct Upload {
    store: SftpStore,
    target: Path,
    temp: Option<tempfile::NamedTempFile>,
    file: Arc<Mutex<tokio::fs::File>>,
    length: u64,
    finished: bool,
}
impl fmt::Debug for Upload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SftpUpload")
            .field("target", &self.target)
            .field("length", &self.length)
            .field("finished", &self.finished)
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
        let Some(length) = offset.checked_add(data.content_length() as u64) else {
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
        let temp = self.temp.take().ok_or_else(|| invalid("no SFTP spool"))?;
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
    use std::collections::BTreeMap;
    #[test]
    fn ini_secrets_paths_and_host_trust_fail_closed() -> Result<()> {
        let key = PrivateKey::random(&mut keys::key::safe_rng(), keys::Algorithm::Ed25519)?;
        let public = key.public_key().to_openssh()?;
        let password = "never-serialize-sftp-password";
        let obscured = crate::config_ini::obscure(password);
        let text = format!(
            "[ssh]\ntype=sftp\nhost=example.com\nuser=fixture-user\npass={obscured}\nhost_keys={public}\n"
        );
        let config = crate::config_ini::load(&text, &BTreeMap::new())?;
        let relative = config.endpoint("ssh:data", true)?;
        let absolute = config.endpoint("ssh:/data", true)?;
        assert_ne!(relative.remote, absolute.remote);
        assert_eq!(relative.root, absolute.root);
        assert_eq!(config.identity(&relative)?, config.identity(&absolute)?);
        let service = config.service(absolute.remote.as_deref().unwrap()).unwrap();
        assert!(matches!(
            service,
            ServiceConfig::Sftp {
                home_relative: false,
                ..
            }
        ));
        let serialized = serde_json::to_string(&config)?;
        let store = config.store(&relative)?;
        for value in [password, obscured.as_str()] {
            assert!(!serialized.contains(value));
            assert!(!format!("{config:?} {store:?}").contains(value));
        }
        let temp = tempfile::tempdir()?;
        let known = temp.path().join("known_hosts");
        std::fs::write(
            &known,
            format!("example.com {public}\n@revoked example.com {public}\n"),
        )?;
        let changed = text.replace(
            &format!("host_keys={public}"),
            &format!("known_hosts_file={}", known.display()),
        );
        let config = crate::config_ini::load(&changed, &BTreeMap::new())?;
        assert!(config.store(&config.endpoint("ssh:data", true)?).is_err());
        Ok(())
    }
    #[test]
    fn metadata_rejects_symlinks_special_types_and_incomplete_snapshots() -> Result<()> {
        let file = FileAttributes {
            permissions: Some(0o100600),
            size: Some(4),
            mtime: Some(123),
            ..Default::default()
        };
        assert_eq!(metadata(&file, Path::parse(" raw ")?)?.size, 4);
        for mode in [0o120777, 0o010600, 0o140600, 0] {
            assert!(
                attrs_type(&FileAttributes {
                    permissions: Some(mode),
                    ..file.clone()
                })
                .is_err()
            );
        }
        assert!(
            metadata(
                &FileAttributes {
                    mtime: None,
                    ..file
                },
                Path::parse("raw")?
            )
            .is_err()
        );
        Ok(())
    }
}
