//! Azure's XML listing ETag may omit the HTTP entity-tag quotes.
//! Keep list/read snapshots equivalent without weakening the copy engine checks.
use async_trait::async_trait;
use futures::{StreamExt, stream::BoxStream};
use object_store::{path::Path, *};
use std::{fmt, sync::Arc};

pub(crate) fn wrap(inner: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    Arc::new(AzureStore { inner })
}
fn snapshot(mut meta: ObjectMeta) -> ObjectMeta {
    if let Some(etag) = &mut meta.e_tag
        && !etag.starts_with('"')
        && !etag.starts_with("W/")
    {
        *etag = format!("\"{etag}\"");
    }
    meta
}
#[derive(Debug)]
struct AzureStore {
    inner: Arc<dyn ObjectStore>,
}
impl fmt::Display for AzureStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Rust native Azure Blob ({})", self.inner)
    }
}
#[async_trait]
impl ObjectStore for AzureStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(path, payload, opts).await
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, opts).await
    }
    async fn get_opts(&self, path: &Path, opts: GetOptions) -> Result<GetResult> {
        let mut result = self.inner.get_opts(path, opts).await?;
        result.meta = snapshot(result.meta);
        Ok(result)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner
            .list(prefix)
            .map(|item| item.map(snapshot))
            .boxed()
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let mut result = self.inner.list_with_delimiter(prefix).await?;
        result.objects = result.objects.into_iter().map(snapshot).collect();
        Ok(result)
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let inner = self.inner.clone();
        paths
            .map(move |path| {
                let inner = inner.clone();
                async move {
                    // Preserve input-stream errors. Only a real delete request's
                    // missing-object response is an idempotent success.
                    let path = path?;
                    match inner.delete(&path).await {
                        Ok(()) | Err(Error::NotFound { .. }) => Ok(path),
                        Err(error) => Err(error),
                    }
                }
            })
            .buffered(8)
            .boxed()
    }
    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, opts).await
    }
}
