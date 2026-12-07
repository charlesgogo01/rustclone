//! Preserve raw keys across OpenDAL's whitespace-trimming operator interface.
//! The service receives the original UTF-8 path; encoded tokens never reach TOS.
use base64::Engine;
use opendal::{Capability, Error, ErrorKind, OperationContext, Result, raw::*};
use std::sync::Arc;
const PREFIX: &str = ".rustclone-raw-path-";
pub(crate) fn encode(path: &str) -> String {
    let path = if path.is_empty() { "/" } else { path };
    format!(
        "{PREFIX}{}{}",
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(path),
        if path.ends_with('/') { "/" } else { "" }
    )
}
fn decode(path: &str) -> Result<String> {
    let value = path
        .trim_end_matches('/')
        .strip_prefix(PREFIX)
        .ok_or_else(|| Error::new(ErrorKind::Unexpected, "raw TOS path token missing"))?;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(value)
        .map_err(|_| Error::new(ErrorKind::Unexpected, "invalid raw TOS path token"))?;
    String::from_utf8(bytes)
        .map_err(|_| Error::new(ErrorKind::Unexpected, "raw TOS path is not UTF-8"))
}
#[derive(Debug)]
pub(crate) struct RawPaths;
impl Layer for RawPaths {
    fn apply_service(&self, inner: Servicer) -> Servicer {
        Arc::new(Paths { inner })
    }
}
#[derive(Debug)]
struct Paths {
    inner: Servicer,
}
impl Service for Paths {
    type Reader = oio::Reader;
    type Writer = oio::Writer;
    type Lister = oio::Lister;
    type Deleter = Deleter;
    type Copier = oio::Copier;
    type Composer = oio::Composer;
    fn info(&self) -> ServiceInfo {
        self.inner.info()
    }
    fn capability(&self) -> Capability {
        self.inner.capability()
    }
    async fn create_dir(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpCreateDir,
    ) -> Result<RpCreateDir> {
        self.inner.create_dir(ctx, &decode(path)?, args).await
    }
    async fn stat(&self, ctx: &OperationContext, path: &str, args: OpStat) -> Result<RpStat> {
        self.inner.stat(ctx, &decode(path)?, args).await
    }
    fn read(&self, ctx: &OperationContext, path: &str, args: OpRead) -> Result<Self::Reader> {
        self.inner.read(ctx, &decode(path)?, args)
    }
    fn write(&self, ctx: &OperationContext, path: &str, args: OpWrite) -> Result<Self::Writer> {
        self.inner.write(ctx, &decode(path)?, args)
    }
    fn list(&self, ctx: &OperationContext, path: &str, args: OpList) -> Result<Self::Lister> {
        self.inner.list(ctx, &decode(path)?, args)
    }
    fn delete(&self, ctx: &OperationContext) -> Result<Self::Deleter> {
        Ok(Deleter(self.inner.delete(ctx)?))
    }
    fn copy(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpCopy,
    ) -> Result<Self::Copier> {
        self.inner.copy(ctx, &decode(from)?, &decode(to)?, args)
    }
    async fn rename(
        &self,
        ctx: &OperationContext,
        from: &str,
        to: &str,
        args: OpRename,
    ) -> Result<RpRename> {
        self.inner
            .rename(ctx, &decode(from)?, &decode(to)?, args)
            .await
    }
    async fn presign(
        &self,
        ctx: &OperationContext,
        path: &str,
        args: OpPresign,
    ) -> Result<RpPresign> {
        self.inner.presign(ctx, &decode(path)?, args).await
    }
}
struct Deleter(oio::Deleter);
impl oio::Delete for Deleter {
    async fn delete(&mut self, path: &str, args: OpDelete) -> Result<()> {
        self.0.delete(&decode(path)?, args).await
    }
    async fn close(&mut self) -> Result<()> {
        self.0.close().await
    }
}
