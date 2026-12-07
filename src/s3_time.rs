//! Conditional S3 self-copy for metadata-only modification-time repair.
use crate::{
    model::*,
    storage::{Config, Remote},
};
use anyhow::{Result, ensure};
use object_store::{
    Attribute, GetOptions,
    aws::AwsAuthorizer,
    client::{HttpConnector, HttpRequestBody, ReqwestConnector},
    path::Path,
};
pub(crate) async fn set(
    config: &Config,
    remote: &Remote,
    endpoint: &Endpoint,
    object: &Snapshot,
    time: &str,
) -> Result<()> {
    let store = config.store(endpoint)?;
    let result = store
        .get_opts(
            &Path::parse(&object.key)?,
            GetOptions {
                head: true,
                if_match: object.etag.clone(),
                ..Default::default()
            },
        )
        .await?;
    crate::engine::unchanged(object, &result.meta)?;
    let key = if endpoint.root.is_empty() {
        object.key.clone()
    } else {
        format!("{}/{}", endpoint.root, object.key)
    };
    let origin = remote.endpoint.clone().unwrap_or_else(|| {
        if remote.kind == "obs" {
            crate::obs::origin(remote)
        } else {
            format!("https://s3.{}.amazonaws.com", remote.region)
        }
    });
    let mut url = reqwest::Url::parse(&origin)?;
    let virtual_hosted = remote.virtual_hosted || remote.kind == "tos";
    if virtual_hosted {
        url.set_host(Some(&format!(
            "{}.{}",
            remote.bucket,
            url.host_str().unwrap()
        )))?;
    }
    {
        let mut path = url
            .path_segments_mut()
            .map_err(|_| anyhow::anyhow!("invalid S3 metadata endpoint"))?;
        path.pop_if_empty();
        if !virtual_hosted {
            path.push(&remote.bucket);
        }
        path.extend(key.split('/'));
    }
    let mut copy = reqwest::Url::parse("https://copy.invalid")?;
    copy.path_segments_mut()
        .unwrap()
        .push(&remote.bucket)
        .extend(key.split('/'));
    let mut request = http::Request::builder()
        .method("PUT")
        .uri(url.as_str())
        .header("content-length", "0")
        .header("x-amz-copy-source", copy.path())
        .header("x-amz-metadata-directive", "REPLACE");
    if let Some(etag) = &object.etag {
        request = request.header("x-amz-copy-source-if-match", etag);
    }
    for (key, value) in &result.attributes {
        let name = match key {
            Attribute::Metadata(key) if key.as_ref() != "mtime" => format!("x-amz-meta-{key}"),
            Attribute::ContentType => "content-type".into(),
            Attribute::CacheControl => "cache-control".into(),
            Attribute::ContentDisposition => "content-disposition".into(),
            Attribute::ContentEncoding => "content-encoding".into(),
            Attribute::StorageClass => "x-amz-storage-class".into(),
            _ => continue,
        };
        request = request.header(name, value.as_ref());
    }
    if let Some(properties) = result.extensions.get::<crate::cloud_hash::S3Properties>() {
        for (key, value) in &properties.0 {
            request = request.header(key, value);
        }
    }
    let mut request = request
        .header("x-amz-meta-mtime", crate::modtime::float_string(time)?)
        .body(HttpRequestBody::empty())?;
    if !remote.unsigned {
        let client = config.s3(remote)?;
        let credentials = client.credentials().get_credential().await?;
        AwsAuthorizer::new(&credentials, "s3", &remote.region)
            .with_sign_payload(remote.kind != "obs")
            .try_authorize(&mut request, None)?;
    }
    let client = ReqwestConnector::default()
        .connect(&object_store::ClientOptions::new().with_allow_http(remote.allow_http))?;
    let response = client
        .execute(request)
        .await
        .map_err(|_| anyhow::anyhow!("S3 modification-time request failed"))?;
    ensure!(
        response.status().is_success(),
        "S3 modification-time request failed: {}",
        response.status()
    );
    // A successful CopyObject HTTP status can still contain an XML error.
    let body = response
        .into_body()
        .bytes()
        .await
        .map_err(|_| anyhow::anyhow!("S3 modification-time response failed"))?;
    ensure!(
        !body.windows(6).any(|s| s == b"<Error"),
        "S3 rejected modification-time self-copy"
    );
    Ok(())
}
