//! ObjectStore encryption wrapper. Plaintext is never spooled to disk.
use crate::{
    crypt::CryptConfig,
    crypt_cipher::{BLOCK, Cipher, ENCRYPTED_BLOCK, HEADER, plaintext_size},
    model::Endpoint,
    native, storage,
};
use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::{FutureExt, StreamExt, TryStreamExt, stream::BoxStream};
use object_store::{path::Path, *};
use std::{fmt, sync::Arc};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
#[derive(Clone)]
pub(crate) struct CryptStore {
    inner: Arc<dyn ObjectStore>,
    config: CryptConfig,
    cipher: Arc<Cipher>,
    base: Endpoint,
}
impl CryptStore {
    pub fn new(
        inner: Arc<dyn ObjectStore>,
        config: CryptConfig,
        cipher: Arc<Cipher>,
        base: Endpoint,
    ) -> Self {
        Self {
            inner,
            config,
            cipher,
            base,
        }
    }
    fn encode(&self, path: &Path) -> object_store::Result<Path> {
        let key = self
            .cipher
            .path(path.as_ref(), false, false, &self.config)
            .map_err(err)?;
        storage::validate_local_key(&self.base, &key).map_err(err)?;
        Path::parse(key).map_err(native::error)
    }
    fn metadata(&self, mut meta: ObjectMeta, plain: &Path) -> object_store::Result<ObjectMeta> {
        meta.location = plain.clone();
        if !self.config.no_data_encryption {
            meta.size = plaintext_size(meta.size).map_err(err)?;
        }
        Ok(meta)
    }
    fn decoded(&self, meta: ObjectMeta) -> object_store::Result<Option<ObjectMeta>> {
        match self
            .cipher
            .path(meta.location.as_ref(), false, true, &self.config)
        {
            Ok(path) => Ok(Some(
                self.metadata(meta, &Path::parse(path).map_err(native::error)?)?,
            )),
            Err(_) if !self.config.strict_names => Ok(None),
            Err(_) => Err(failure("crypt listing contains an undecodable filename")),
        }
    }
}
fn err(error: anyhow::Error) -> Error {
    failure(&error.to_string())
}
fn failure(message: &str) -> Error {
    Error::Generic {
        store: "crypt",
        source: std::io::Error::other(message.to_string()).into(),
    }
}
impl fmt::Debug for CryptStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CryptStore(keys redacted)")
    }
}
impl fmt::Display for CryptStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Rust native Rclone crypt")
    }
}
struct ReadState {
    input: BoxStream<'static, object_store::Result<Bytes>>,
    tail: Bytes,
    block: BytesMut,
    cipher: Arc<Cipher>,
    nonce: [u8; 24],
    index: u64,
    last: u64,
    encrypted_size: u64,
    range: std::ops::Range<u64>,
}
impl ReadState {
    async fn next(mut self) -> object_store::Result<Option<(Bytes, Self)>> {
        if self.index >= self.last {
            if !self.tail.is_empty() {
                return Err(failure("crypt underlying range contains extra bytes"));
            }
            while let Some(bytes) = self.input.try_next().await? {
                if !bytes.is_empty() {
                    return Err(failure("crypt underlying range contains extra bytes"));
                }
            }
            return Ok(None);
        }
        let start = HEADER + self.index * ENCRYPTED_BLOCK;
        let length = (self.encrypted_size - start).min(ENCRYPTED_BLOCK) as usize;
        while self.block.len() < length {
            if self.tail.is_empty() {
                self.tail = self
                    .input
                    .try_next()
                    .await?
                    .ok_or_else(|| failure("truncated crypt data block"))?;
            }
            let n = (length - self.block.len()).min(self.tail.len());
            self.block.extend_from_slice(&self.tail.split_to(n));
        }
        let plain = self
            .cipher
            .block(&self.nonce, self.index, &self.block, true)
            .map_err(err)?;
        self.block.clear();
        let base = self.index * BLOCK;
        let first = self.range.start.saturating_sub(base) as usize;
        let last = (self.range.end - base).min(plain.len() as u64) as usize;
        if first > last || last > plain.len() {
            return Err(failure("invalid decrypted crypt block length"));
        }
        self.index += 1;
        Ok(Some((Bytes::copy_from_slice(&plain[first..last]), self)))
    }
}
#[async_trait]
impl ObjectStore for CryptStore {
    async fn put_opts(
        &self,
        path: &Path,
        data: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        let path = self.encode(path)?;
        if self.config.no_data_encryption {
            return self.inner.put_opts(&path, data, opts).await;
        }
        let header = Cipher::header();
        let nonce = Cipher::nonce(&header).map_err(err)?;
        let mut encrypted = header;
        let mut pending = BytesMut::with_capacity(BLOCK as usize);
        let mut index = 0;
        for mut bytes in data {
            while !bytes.is_empty() {
                let n = (BLOCK as usize - pending.len()).min(bytes.len());
                pending.extend_from_slice(&bytes.split_to(n));
                if pending.len() == BLOCK as usize {
                    encrypted.extend(
                        self.cipher
                            .block(&nonce, index, &pending, false)
                            .map_err(err)?,
                    );
                    pending.clear();
                    index += 1;
                }
            }
        }
        if !pending.is_empty() {
            encrypted.extend(
                self.cipher
                    .block(&nonce, index, &pending, false)
                    .map_err(err)?,
            );
        }
        self.inner.put_opts(&path, encrypted.into(), opts).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        let encoded = self.encode(path)?;
        if self.config.no_data_encryption {
            return self.inner.put_multipart_opts(&encoded, opts).await;
        }
        let temp = tempfile::NamedTempFile::new().map_err(native::error)?;
        let header = Cipher::header();
        let nonce = Cipher::nonce(&header).map_err(err)?;
        let mut file = tokio::fs::File::from_std(temp.reopen().map_err(native::error)?);
        file.write_all(&header).await.map_err(native::error)?;
        Ok(Box::new(Upload {
            store: self.inner.clone(),
            path: encoded,
            temp: Some(temp),
            state: Arc::new(tokio::sync::Mutex::new(WriteState {
                file,
                pending: BytesMut::with_capacity(BLOCK as usize),
                nonce,
                index: 0,
                cipher: self.cipher.clone(),
                failed: false,
            })),
            opts,
            previous: None,
            finished: false,
        }))
    }
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
        let encoded = self.encode(path)?;
        if self.config.no_data_encryption {
            let mut result = self.inner.get_opts(&encoded, opts).await?;
            result.meta.location = path.clone();
            return Ok(result);
        }
        let raw = self
            .inner
            .get_opts(
                &encoded,
                GetOptions {
                    head: true,
                    version: opts.version.clone(),
                    ..Default::default()
                },
            )
            .await?
            .meta;
        let meta = self.metadata(raw.clone(), path)?;
        opts.check_preconditions(&meta)?;
        let range = opts
            .range
            .as_ref()
            .map(|r| r.as_range(meta.size).map_err(native::error))
            .transpose()?
            .unwrap_or(0..meta.size);
        let payload = if opts.head {
            futures::stream::empty().boxed()
        } else {
            let options = |range| GetOptions {
                if_match: raw.e_tag.clone(),
                version: raw.version.clone(),
                range: Some(GetRange::Bounded(range)),
                ..Default::default()
            };
            let header = self
                .inner
                .get_opts(&encoded, options(0..HEADER))
                .await?
                .bytes()
                .await?;
            let nonce = Cipher::nonce(&header).map_err(err)?;
            if range.is_empty() {
                futures::stream::empty().boxed()
            } else {
                let first = range.start / BLOCK;
                let last = range.end.div_ceil(BLOCK);
                let input = self
                    .inner
                    .get_opts(
                        &encoded,
                        options(
                            (HEADER + first * ENCRYPTED_BLOCK)
                                ..HEADER
                                    .saturating_add(last.saturating_mul(ENCRYPTED_BLOCK))
                                    .min(raw.size),
                        ),
                    )
                    .await?
                    .into_stream();
                let state = ReadState {
                    input,
                    tail: Bytes::new(),
                    block: BytesMut::with_capacity(ENCRYPTED_BLOCK as usize),
                    cipher: self.cipher.clone(),
                    nonce,
                    index: first,
                    last,
                    encrypted_size: raw.size,
                    range: range.clone(),
                };
                futures::stream::try_unfold(state, ReadState::next).boxed()
            }
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(payload),
            meta,
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        if self.base.remote.is_none()
            && std::path::Path::new(&self.base.root).exists()
            && let Err(error) = storage::reject_symlinks(std::path::Path::new(&self.base.root))
        {
            return futures::stream::once(async { Err(err(error)) }).boxed();
        }
        let prefix = prefix.cloned();
        let this = self.clone();
        // Encryption is not prefix-preserving within a path segment. Listing
        // the parent directory covers both an exact object and descendants.
        let encrypted = prefix
            .as_ref()
            .and_then(|p| p.as_ref().rsplit_once('/').map(|(parent, _)| parent))
            .map(|parent| {
                self.cipher
                    .path(parent, true, false, &self.config)
                    .and_then(|p| Ok(Path::parse(p)?))
            });
        let encrypted = match encrypted.transpose() {
            Ok(v) => v,
            Err(e) => return futures::stream::once(async { Err(err(e)) }).boxed(),
        };
        self.inner
            .list(encrypted.as_ref())
            .filter_map(move |item| {
                let result = item.and_then(|meta| this.decoded(meta));
                let result = match result {
                    Ok(Some(meta))
                        if prefix
                            .as_ref()
                            .is_none_or(|p| meta.location.prefix_matches(p)) =>
                    {
                        Some(Ok(meta))
                    }
                    Ok(_) => None,
                    Err(e) => Some(Err(e)),
                };
                futures::future::ready(result)
            })
            .boxed()
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        let mut directories = std::collections::BTreeSet::new();
        let mut objects = Vec::new();
        let prefix = prefix.cloned().unwrap_or_default();
        let mut stream = self.list(Some(&prefix));
        while let Some(meta) = stream.try_next().await? {
            let location = meta.location.clone();
            if let Some(mut parts) = location.prefix_match(&prefix)
                && let Some(first) = parts.next()
            {
                if parts.next().is_some() {
                    directories.insert(prefix.clone().join(first));
                } else {
                    objects.push(meta);
                }
            }
        }
        Ok(ListResult {
            common_prefixes: directories.into_iter().collect(),
            objects,
            extensions: Default::default(),
        })
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        let this = self.clone();
        paths
            .then(move |path| {
                let this = this.clone();
                async move {
                    let path = path?;
                    match this.inner.delete(&this.encode(&path)?).await {
                        Ok(()) | Err(Error::NotFound { .. }) => (),
                        Err(error) => return Err(error),
                    }
                    Ok(path)
                }
            })
            .boxed()
    }
    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        opts: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner
            .copy_opts(&self.encode(from)?, &self.encode(to)?, opts)
            .await
    }
}
struct WriteState {
    file: tokio::fs::File,
    pending: BytesMut,
    nonce: [u8; 24],
    index: u64,
    cipher: Arc<Cipher>,
    failed: bool,
}
impl WriteState {
    async fn part(&mut self, data: PutPayload) -> object_store::Result<()> {
        for mut bytes in data {
            while !bytes.is_empty() {
                let n = (BLOCK as usize - self.pending.len()).min(bytes.len());
                self.pending.extend_from_slice(&bytes.split_to(n));
                if self.pending.len() == BLOCK as usize {
                    self.flush_block().await?;
                }
            }
        }
        Ok(())
    }
    async fn flush_block(&mut self) -> object_store::Result<()> {
        let encrypted = self
            .cipher
            .block(&self.nonce, self.index, &self.pending, false)
            .map_err(err)?;
        self.file
            .write_all(&encrypted)
            .await
            .map_err(native::error)?;
        self.index += 1;
        self.pending.clear();
        Ok(())
    }
}
struct Upload {
    store: Arc<dyn ObjectStore>,
    path: Path,
    temp: Option<tempfile::NamedTempFile>,
    state: Arc<tokio::sync::Mutex<WriteState>>,
    opts: PutMultipartOptions,
    previous: Option<tokio::sync::oneshot::Receiver<bool>>,
    finished: bool,
}
impl fmt::Debug for Upload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CryptUpload(ciphertext spool)")
    }
}
#[async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        if self.finished {
            return futures::future::ready(Err(failure("crypt upload already finished"))).boxed();
        }
        let previous = self.previous.take();
        let (sender, receiver) = tokio::sync::oneshot::channel();
        self.previous = Some(receiver);
        let state = self.state.clone();
        async move {
            if let Some(previous) = previous
                && previous.await != Ok(true)
            {
                return Err(failure(
                    "previous crypt upload part failed or was cancelled",
                ));
            }
            let mut state = state.lock().await;
            if state.failed {
                return Err(failure("crypt upload previously failed"));
            }
            let result = state.part(data).await;
            state.failed = result.is_err();
            let _ = sender.send(result.is_ok());
            result
        }
        .boxed()
    }
    async fn complete(&mut self) -> object_store::Result<PutResult> {
        if self.finished {
            return Err(failure("crypt upload already finished"));
        }
        self.finished = true;
        if let Some(previous) = self.previous.take()
            && previous.await != Ok(true)
        {
            return Err(failure("crypt upload has incomplete parts"));
        }
        {
            let mut state = self.state.lock().await;
            if state.failed {
                return Err(failure("crypt upload previously failed"));
            }
            if !state.pending.is_empty() {
                state.flush_block().await?;
            }
            state.file.flush().await.map_err(native::error)?;
            state.file.sync_all().await.map_err(native::error)?;
        }
        let temp = self
            .temp
            .take()
            .ok_or_else(|| failure("crypt ciphertext spool missing"))?;
        let mut file = tokio::fs::File::open(temp.path())
            .await
            .map_err(native::error)?;
        let length = file.metadata().await.map_err(native::error)?.len();
        let chunk = length.div_ceil(10000).div_ceil(1024 * 1024).max(8) * 1024 * 1024;
        let mut extensions = self.opts.extensions.clone();
        extensions.insert(crate::native::UploadTuning {
            chunk_size: usize::try_from(chunk).map_err(native::error)?,
        });
        let mut writer = object_store::buffered::BufWriter::with_capacity(
            self.store.clone(),
            self.path.clone(),
            usize::try_from(chunk).map_err(native::error)?,
        )
        .with_max_concurrency(2)
        .with_attributes(self.opts.attributes.clone())
        .with_tags(self.opts.tags.clone())
        .with_extensions(extensions);
        let result = async {
            let mut bytes = vec![0; 1024 * 1024];
            loop {
                let n = file.read(&mut bytes).await.map_err(native::error)?;
                if n == 0 {
                    break;
                }
                writer.put(Bytes::copy_from_slice(&bytes[..n])).await?;
            }
            writer.shutdown().await.map_err(native::error)?;
            Ok::<_, Error>(())
        }
        .await;
        if let Err(error) = result {
            let _ = writer.abort().await;
            return Err(error);
        }
        let meta = self.store.head(&self.path).await?;
        Ok(PutResult {
            e_tag: meta.e_tag,
            version: meta.version,
            extensions: Default::default(),
        })
    }
    async fn abort(&mut self) -> object_store::Result<()> {
        self.finished = true;
        self.temp.take();
        Ok(())
    }
}
