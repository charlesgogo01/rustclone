//! Capture provider checksum fields without trusting opaque ETags or user metadata.
use anyhow::{Context, Result, ensure};
use base64::Engine;
use object_store::{
    ClientOptions, Extensions,
    client::{
        HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService,
        ReqwestConnector,
    },
};
#[derive(Clone, Debug)]
pub(crate) enum Captured {
    Azure(Option<Vec<u8>>),
    Gcs(Option<serde_json::Value>),
}
#[derive(Debug)]
pub(crate) struct AzureConnector;
#[derive(Debug)]
pub(crate) struct S3Connector(pub(crate) crate::adaptive::Governor);
#[derive(Clone)]
pub(crate) struct S3Properties(pub http::HeaderMap);
impl std::fmt::Debug for S3Properties {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("S3Properties(redacted)")
    }
}
impl HttpConnector for S3Connector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(S3Client(
            ReqwestConnector::default().connect(options)?,
            self.0.clone(),
        )))
    }
}
#[derive(Debug)]
struct S3Client(HttpClient, crate::adaptive::Governor);
#[async_trait::async_trait]
impl HttpService for S3Client {
    async fn call(&self, request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
        let head = request.method() == http::Method::HEAD;
        let listing = request
            .uri()
            .query()
            .is_some_and(|q| q.split('&').any(|v| v.starts_with("list-type=")));
        let _permit = if listing {
            Some(self.1.acquire().await)
        } else {
            None
        };
        let start = std::time::Instant::now();
        let mut response = self.0.execute(request).await?;
        if head || listing || !response.status().is_success() {
            self.1.observe(response.status().as_u16(), start.elapsed());
        }
        if head && response.status().is_success() {
            let mut headers = http::HeaderMap::new();
            for name in [
                "content-language",
                "expires",
                "x-amz-website-redirect-location",
            ] {
                if let Some(value) = response.headers().get(name) {
                    headers.insert(name, value.clone());
                }
            }
            response.extensions_mut().insert(S3Properties(headers));
        }
        Ok(response)
    }
}
impl HttpConnector for AzureConnector {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(AzureClient(
            ReqwestConnector::default().connect(options)?,
        )))
    }
}
#[derive(Debug)]
struct AzureClient(HttpClient);
#[async_trait::async_trait]
impl HttpService for AzureClient {
    async fn call(&self, request: HttpRequest) -> std::result::Result<HttpResponse, HttpError> {
        let head = request.method() == http::Method::HEAD;
        let mut response = self.0.execute(request).await?;
        if head && response.status().is_success() {
            let value = response
                .headers()
                .get("content-md5")
                .map(|v| v.as_bytes().to_vec());
            response.extensions_mut().insert(Captured::Azure(value));
        }
        Ok(response)
    }
}
pub(crate) fn decode(extensions: &Extensions) -> Result<Option<String>> {
    let captured = extensions
        .get::<Captured>()
        .context("provider checksum metadata missing from transport")?;
    let (encoded, strict) = match captured {
        Captured::Azure(value) => (value.as_deref().unwrap_or_default().to_vec(), true),
        Captured::Gcs(None | Some(serde_json::Value::Null)) => return Ok(None),
        Captured::Gcs(Some(serde_json::Value::String(value))) => (value.as_bytes().to_vec(), false),
        Captured::Gcs(Some(_)) => anyhow::bail!("invalid GCS checksum metadata type"),
    };
    if encoded.is_empty() {
        return Ok(None);
    }
    // Go's standard Base64 decoder ignores CR/LF and permits nonzero pad bits.
    let encoded: Vec<u8> = encoded
        .into_iter()
        .filter(|b| !matches!(b, b'\r' | b'\n'))
        .collect();
    let engine = base64::engine::general_purpose::GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        base64::engine::general_purpose::GeneralPurposeConfig::new()
            .with_decode_allow_trailing_bits(true),
    );
    let decoded = match engine.decode(encoded) {
        Ok(bytes) => bytes,
        Err(_) if !strict => return Ok(None),
        Err(_) => anyhow::bail!("invalid Azure Content-MD5 encoding"),
    };
    if decoded.is_empty() {
        return Ok(None);
    }
    ensure!(
        decoded.len() == 16,
        "provider checksum metadata has invalid MD5 length"
    );
    Ok(Some(hex::encode(decoded)))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn provider_md5_fields_preserve_distinct_missing_invalid_and_base64_rules() -> Result<()> {
        let known = "1B2M2Y8AsgTpgAmY7PhCfg==";
        let hex = "d41d8cd98f00b204e9800998ecf8427e";
        for value in [
            Captured::Azure(Some(known.as_bytes().to_vec())),
            Captured::Gcs(Some(serde_json::json!(known))),
            Captured::Gcs(Some(serde_json::json!("1B2M2Y8A\r\nsgTpgAmY7PhCfg=="))),
        ] {
            let mut extensions = Extensions::new();
            extensions.insert(value);
            assert_eq!(decode(&extensions)?, Some(hex.into()));
        }
        for value in [
            Captured::Azure(None),
            Captured::Gcs(None),
            Captured::Gcs(Some(serde_json::json!("bad Base64"))),
        ] {
            let mut extensions = Extensions::new();
            extensions.insert(value);
            assert!(decode(&extensions)?.is_none());
        }
        for value in [
            Captured::Azure(Some(b"bad Base64".to_vec())),
            Captured::Gcs(Some(serde_json::json!(42))),
            Captured::Gcs(Some(serde_json::json!("eA=="))),
        ] {
            let mut extensions = Extensions::new();
            extensions.insert(value);
            assert!(decode(&extensions).is_err());
        }
        Ok(())
    }
}
