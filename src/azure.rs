//! Azure Blob connection definitions and native Rclone configuration mapping.
use crate::{config_ini::Secrets, storage};
use anyhow::{Context, Result, bail, ensure};
use object_store::{ObjectStore, azure::MicrosoftAzureBuilder, path::Path, prefix::PrefixStore};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};
struct PrivateCredential(object_store::azure::AzureCredentialProvider);
impl std::fmt::Debug for PrivateCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AzureCredential(redacted)")
    }
}
#[async_trait::async_trait]
impl object_store::client::CredentialProvider for PrivateCredential {
    type Credential = object_store::azure::AzureCredential;
    async fn get_credential(&self) -> object_store::Result<Arc<Self::Credential>> {
        self.0.get_credential().await
    }
}

pub(crate) const EMULATOR_ACCOUNT: &str = "devstoreaccount1";
// Microsoft's public development-only Azurite key, not a cloud credential.
pub(crate) const EMULATOR_KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AzureConfig {
    pub account: String,
    #[serde(default)]
    pub container: String,
    #[serde(default)]
    pub endpoint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access_key_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sas_token_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bearer_token_env: Option<String>,
    #[serde(default)]
    pub anonymous: bool,
    #[serde(default)]
    pub allow_http: bool,
    /// A container-scoped SAS must not be remapped to another container.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sas_container: Option<String>,
}
impl AzureConfig {
    pub(crate) fn validate(&self) -> Result<reqwest::Url> {
        ensure!(
            (self.account.is_empty() && self.sas_token_env.is_some() && !self.endpoint.is_empty())
                || (!self.account.is_empty()
                    && self.account.len() <= 24
                    && self
                        .account
                        .bytes()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())),
            "invalid Azure storage account name"
        );
        if !self.container.is_empty() {
            validate_container(&self.container)?;
        }
        if let Some(container) = &self.sas_container {
            validate_container(container)?;
            ensure!(
                self.container.is_empty() || &self.container == container,
                "Azure path does not match SAS container restriction"
            );
        }
        let count = usize::from(self.access_key_env.is_some())
            + usize::from(self.sas_token_env.is_some())
            + usize::from(self.bearer_token_env.is_some())
            + usize::from(self.anonymous);
        ensure!(
            count == 1,
            "choose exactly one Azure shared key, SAS, bearer token or anonymous authentication mode"
        );
        let endpoint = if self.endpoint.is_empty() {
            format!("https://{}.blob.core.windows.net", self.account)
        } else {
            self.endpoint.clone()
        };
        let mut url = reqwest::Url::parse(&endpoint)
            .map_err(|_| anyhow::anyhow!("invalid Azure service endpoint"))?;
        ensure!(
            url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
                && url.port() != Some(0),
            "Azure endpoint must exclude credentials, query and fragment"
        );
        ensure!(
            url.scheme() == "https" || (self.allow_http && url.scheme() == "http"),
            "Azure requires HTTPS unless allow_http is enabled"
        );
        let path = Path::from_url_path(url.path())
            .map_err(|_| anyhow::anyhow!("invalid Azure endpoint path"))?;
        ensure!(
            path.as_ref().is_empty() || path.as_ref() == self.account,
            "Azure endpoint path must be empty or the account name for path-style emulators"
        );
        if let Some((account, _)) = cloud_host(url.host_str().unwrap()) {
            ensure!(
                account == self.account,
                "Azure endpoint account does not match configuration"
            );
        }
        let normalized = if path.as_ref().is_empty() {
            "/".to_string()
        } else {
            format!("/{}", self.account)
        };
        url.set_path(&normalized);
        Ok(url)
    }
    pub(crate) fn identity(&self) -> Result<String> {
        let url = self.validate()?;
        if url.scheme() == "https"
            && url.port().is_none()
            && url.path() == "/"
            && let Some((account, cloud)) = cloud_host(url.host_str().unwrap())
        {
            return Ok(format!("azure|{cloud}|{account}|{}", self.container));
        }
        // A custom endpoint's physical namespace must not change merely because
        // a SAS profile supplied a different signing-account string.
        Ok(format!(
            "azure|{}|{}",
            url.as_str().trim_end_matches('/'),
            self.container
        ))
    }
    pub(crate) fn store(
        &self,
        root: &str,
        env: &impl Fn(&str) -> Result<String>,
    ) -> Result<Arc<dyn ObjectStore>> {
        let store = self.client(env)?;
        storage::validate_key(root, true)?;
        Ok(crate::azure_store::wrap(Arc::new(PrefixStore::new(
            store,
            Path::parse(root)?,
        ))))
    }
    fn client(
        &self,
        env: &impl Fn(&str) -> Result<String>,
    ) -> Result<object_store::azure::MicrosoftAzure> {
        let endpoint = self.validate()?;
        ensure!(
            !self.container.is_empty(),
            "Azure paths require a container"
        );
        let mut builder = MicrosoftAzureBuilder::new()
            .with_account(&self.account)
            .with_container_name(&self.container)
            .with_endpoint(endpoint.as_str().trim_end_matches('/').into())
            .with_allow_http(self.allow_http)
            .with_skip_signature(self.anonymous)
            .with_http_connector(crate::cloud_hash::AzureConnector);
        if let Some(name) = &self.access_key_env {
            builder = builder.with_access_key(env(name)?);
        }
        if let Some(name) = &self.sas_token_env {
            builder = builder.with_sas_authorization(sas_pairs(&env(name)?)?);
        }
        if let Some(name) = &self.bearer_token_env {
            builder = builder.with_bearer_token_authorization(env(name)?);
        }
        if self.anonymous {
            builder = builder.with_bearer_token_authorization(String::new());
        }
        // Builder diagnostics can include invalid credential contents. Keep the
        // config error generic; runtime SAS requests use the SDK's sensitive flag.
        let parsed = builder
            .clone()
            .build()
            .map_err(|_| anyhow::anyhow!("invalid Azure connection or credential settings"))?;
        // The SDK's static provider Debug prints raw SAS/bearer values and key
        // bytes. Reuse its credential parser behind a redacted provider so store
        // and multipart Debug representations cannot expose these values.
        let store = builder
            .with_credentials(Arc::new(PrivateCredential(parsed.credentials().clone())))
            .build()
            .map_err(|_| anyhow::anyhow!("invalid Azure connection or credential settings"))?;
        Ok(store)
    }
    pub(crate) async fn set_time(
        &self,
        config: &storage::Config,
        endpoint: &crate::model::Endpoint,
        object: &crate::model::Snapshot,
        time: &str,
    ) -> Result<()> {
        use object_store::{
            Attribute, GetOptions,
            client::{HttpConnector, HttpRequestBody, ReqwestConnector},
        };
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
        let mut url = self.validate()?;
        url.path_segments_mut()
            .map_err(|_| anyhow::anyhow!("invalid Azure metadata origin"))?
            .pop_if_empty()
            .push(&self.container)
            .extend(endpoint.root.split('/').filter(|s| !s.is_empty()))
            .extend(object.key.split('/'));
        url.query_pairs_mut().append_pair("comp", "metadata");
        let mut request = http::Request::builder()
            .method("PUT")
            .uri(url.as_str())
            .header("content-length", "0");
        if let Some(etag) = &object.etag {
            request = request.header("if-match", etag);
        }
        for (key, value) in &result.attributes {
            if let Attribute::Metadata(key) = key
                && key.as_ref() != "mtime"
            {
                request = request.header(format!("x-ms-meta-{key}"), value.as_ref());
            }
        }
        let mut request = request
            .header(
                "x-ms-meta-mtime",
                crate::modtime::canonical(crate::modtime::parse(time)?),
            )
            .body(HttpRequestBody::empty())?;
        if !self.anonymous {
            let native = self.client(&|name| config.env(name))?;
            let credential = native.credentials().get_credential().await?;
            object_store::azure::AzureAuthorizer::new(&credential, &self.account)
                .try_authorize(&mut request)?;
        }
        let client = ReqwestConnector::default()
            .connect(&object_store::ClientOptions::new().with_allow_http(self.allow_http))?;
        let response = client
            .execute(request)
            .await
            .map_err(|_| anyhow::anyhow!("Azure modification-time request failed"))?;
        ensure!(
            response.status().is_success(),
            "Azure modification-time request failed: {}",
            response.status()
        );
        Ok(())
    }
}
fn cloud_host(host: &str) -> Option<(&str, &str)> {
    for suffix in [
        "blob.core.windows.net",
        "blob.core.usgovcloudapi.net",
        "blob.core.chinacloudapi.cn",
    ] {
        if let Some(account) = host.strip_suffix(&format!(".privatelink.{suffix}")) {
            return Some((account, suffix));
        }
        if let Some(account) = host.strip_suffix(&format!(".{suffix}")) {
            return Some((account, suffix));
        }
    }
    None
}
pub(crate) fn validate_container(container: &str) -> Result<()> {
    storage::validate_key(container, false)?;
    ensure!(
        !container.contains('/'),
        "container name cannot contain a slash"
    );
    Ok(())
}
pub(crate) fn name(remote: &str, container: &str) -> String {
    format!(
        "@ini-azure/{}/{}",
        hex::encode(remote),
        hex::encode(container)
    )
}
pub(crate) fn namespace(name: &str) -> Option<(String, String)> {
    let (remote, container) = name.strip_prefix("@ini-azure/")?.split_once('/')?;
    let remote = String::from_utf8(hex::decode(remote).ok()?).ok()?;
    let container = String::from_utf8(hex::decode(container).ok()?).ok()?;
    validate_container(&container).ok()?;
    Some((remote, container))
}
fn boolean(value: &str) -> Result<bool> {
    match value.to_ascii_lowercase().as_str() {
        "" | "false" | "0" | "f" => Ok(false),
        "true" | "1" | "t" => Ok(true),
        _ => bail!("invalid Azure boolean option"),
    }
}
pub(crate) fn sas_pairs(token: &str) -> Result<Vec<(String, String)>> {
    let url = reqwest::Url::parse(&format!(
        "https://sas.invalid/?{}",
        token.trim_start_matches('?')
    ))
    .map_err(|_| anyhow::anyhow!("invalid Azure SAS token"))?;
    let pairs = url
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect::<Vec<_>>();
    let mut names = std::collections::BTreeSet::new();
    for (name, _) in &pairs {
        ensure!(names.insert(name), "duplicate Azure SAS parameter");
    }
    ensure!(
        pairs.iter().any(|(k, v)| k == "sig" && !v.is_empty()),
        "Azure SAS requires a signature"
    );
    ensure!(
        !pairs.iter().any(|(k, v)| k == "sr" && v != "c"),
        "only container or account-scoped Azure SAS is supported natively"
    );
    Ok(pairs)
}
fn sas_url(value: &str, account: &str) -> Result<(String, String, Option<String>, String)> {
    let mut url =
        reqwest::Url::parse(value).map_err(|_| anyhow::anyhow!("invalid Azure SAS URL"))?;
    ensure!(
        matches!(url.scheme(), "https" | "http")
            && url.host_str().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none(),
        "invalid Azure SAS URL"
    );
    let token = url
        .query()
        .context("Azure SAS URL requires query credentials")?
        .to_string();
    sas_pairs(&token)?;
    let path = Path::from_url_path(url.path())
        .map_err(|_| anyhow::anyhow!("invalid Azure SAS resource path"))?
        .to_string();
    let parts = path
        .split('/')
        .filter(|p| !p.is_empty())
        .collect::<Vec<_>>();
    let inferred = cloud_host(url.host_str().unwrap()).map(|(account, _)| account.to_string());
    let account = if account.is_empty() {
        inferred
            .or_else(|| {
                (url.host_str() == Some("localhost")
                    || url.host_str().unwrap().parse::<std::net::IpAddr>().is_ok())
                .then(|| parts.first().map(|s| s.to_string()))
                .flatten()
            })
            .unwrap_or_default()
    } else {
        account.into()
    };
    let path_style =
        cloud_host(url.host_str().unwrap()).is_none() && parts.first() == Some(&account.as_str());
    let resources = if path_style {
        &parts[1..]
    } else {
        parts.as_slice()
    };
    ensure!(
        resources.len() <= 1,
        "blob-scoped or prefix-scoped SAS URLs are unsupported"
    );
    let container = resources.first().map(|s| s.to_string());
    if let Some(container) = &container {
        validate_container(container)?;
    }
    url.set_query(None);
    let service_path = if path_style {
        format!("/{account}")
    } else {
        "/".into()
    };
    url.set_path(&service_path);
    Ok((
        account,
        url.as_str().trim_end_matches('/').into(),
        container,
        token,
    ))
}
fn connection(value: &str) -> Result<BTreeMap<String, String>> {
    let mut fields = BTreeMap::new();
    for item in value.split(';').filter(|s| !s.is_empty()) {
        let (name, value) = item
            .split_once('=')
            .context("invalid Azure connection string")?;
        ensure!(
            [
                "DefaultEndpointsProtocol",
                "AccountName",
                "AccountKey",
                "SharedAccessSignature",
                "BlobEndpoint",
                "EndpointSuffix",
                "UseDevelopmentStorage",
                "DevelopmentStorageProxyUri",
                "QueueEndpoint",
                "TableEndpoint",
                "FileEndpoint"
            ]
            .contains(&name),
            "unsupported Azure connection-string option"
        );
        ensure!(
            fields.insert(name.into(), value.into()).is_none(),
            "duplicate Azure connection-string field"
        );
    }
    Ok(fields)
}
pub(crate) fn from_rclone(
    remote: &str,
    values: &BTreeMap<String, String>,
    secrets: &mut Secrets,
) -> Result<AzureConfig> {
    let get = |key: &str| values.get(key).cloned().unwrap_or_default();
    ensure!(
        !boolean(&get("env_auth"))?,
        "Azure default environment/CLI/MSI credential chain is not implemented natively"
    );
    ensure!(
        !boolean(&get("hns"))? && !boolean(&get("directory_markers"))?,
        "Azure hierarchical namespaces and directory markers are not implemented natively"
    );
    boolean(&get("no_check_container"))?;
    let mut account = get("account");
    let mut key = get("key");
    let mut endpoint = get("endpoint");
    let mut token = None;
    let mut sas_container = None;
    if boolean(&get("use_emulator"))? {
        if account.is_empty() {
            account = EMULATOR_ACCOUNT.into();
        }
        if key.is_empty() {
            key = EMULATOR_KEY.into();
        }
        if endpoint.is_empty() {
            endpoint = format!("http://127.0.0.1:10000/{EMULATOR_ACCOUNT}");
        }
    } else if !account.is_empty() && !key.is_empty() {
        // Upstream chooses explicit account/key before SAS/connection string.
    } else if !get("sas_url").is_empty() {
        (account, endpoint, sas_container, token) = {
            let (a, e, c, t) = sas_url(&get("sas_url"), &account)?;
            (a, e, c, Some(t))
        };
        key.clear();
    } else if !get("connection_string").is_empty() {
        let fields = connection(&get("connection_string"))?;
        let field = |key: &str| fields.get(key).cloned().unwrap_or_default();
        if boolean(&field("UseDevelopmentStorage"))? {
            ensure!(
                field("DevelopmentStorageProxyUri").is_empty(),
                "development-storage proxy connection strings are unsupported"
            );
            account = EMULATOR_ACCOUNT.into();
            key = EMULATOR_KEY.into();
            endpoint = format!("http://127.0.0.1:10000/{EMULATOR_ACCOUNT}");
        } else {
            account = field("AccountName");
            key = field("AccountKey");
            let sas = field("SharedAccessSignature");
            ensure!(
                key.is_empty() || sas.is_empty(),
                "ambiguous Azure connection-string credentials"
            );
            token = (!sas.is_empty()).then_some(sas);
            endpoint = field("BlobEndpoint");
            if endpoint.is_empty() {
                let scheme = field("DefaultEndpointsProtocol");
                let scheme = if scheme.is_empty() { "https" } else { &scheme };
                let suffix = field("EndpointSuffix");
                let suffix = if suffix.is_empty() {
                    "core.windows.net"
                } else {
                    &suffix
                };
                endpoint = format!("{scheme}://{account}.blob.{suffix}");
            }
        }
    }
    if !account.is_empty() && key.is_empty() && token.is_none() && endpoint.is_empty() {
        endpoint = format!("https://{account}.blob.core.windows.net");
    }
    let access_key_env = (!key.is_empty()).then(|| secrets.insert(remote, "azure_key", key));
    let sas_token_env = token
        .map(|token| {
            sas_pairs(&token)?;
            Ok::<_, anyhow::Error>(secrets.insert(remote, "azure_sas", token))
        })
        .transpose()?;
    let config = AzureConfig {
        account,
        container: String::new(),
        allow_http: endpoint.starts_with("http://"),
        endpoint,
        anonymous: access_key_env.is_none() && sas_token_env.is_none(),
        access_key_env,
        sas_token_env,
        bearer_token_env: None,
        sas_container,
    };
    config.validate()?;
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::native::ServiceConfig;
    use futures::TryStreamExt;
    #[test]
    fn native_ini_namespaces_credentials_and_cloud_aliases() -> Result<()> {
        let text = format!(
            "[az]\ntype=azureblob\naccount={EMULATOR_ACCOUNT}\nkey={EMULATOR_KEY}\nendpoint=http://127.0.0.1:10000/{EMULATOR_ACCOUNT}\nhns=false\n[alias]\ntype=alias\nremote=az:first/data\n"
        );
        let config = crate::config_ini::load(&text, &BTreeMap::new())?;
        let first = config.endpoint("az:first/data", true)?;
        let alias = config.endpoint("alias:", true)?;
        let other = config.endpoint("az:second/data", true)?;
        assert_eq!(first, alias);
        assert!(config.endpoints_overlap(&first, &alias)?);
        assert!(!config.endpoints_overlap(&first, &other)?);
        let store = config.store(&first)?;
        let debug = format!("{store:?}");
        assert!(debug.contains("AzureCredential(redacted)"));
        assert!(!debug.contains("AccessKey("));
        assert!(!serde_json::to_string(&config)?.contains(EMULATOR_KEY));
        assert!(!format!("{config:?}").contains(EMULATOR_KEY));
        let rotated = crate::config_ini::load(
            &text.replace(EMULATOR_KEY, "Y2hhbmdlZC1maXh0dXJlLWtleQ=="),
            &BTreeMap::new(),
        )?;
        assert_eq!(config.fingerprint()?, rotated.fingerprint()?);
        let base = config.rclone_azure["az"].clone();
        let mut public = base.clone();
        public.account = "fixtureaccount".into();
        public.endpoint = "https://fixtureaccount.blob.core.windows.net".into();
        public.container = "first".into();
        public.allow_http = false;
        let mut private = public.clone();
        private.endpoint = "https://fixtureaccount.privatelink.blob.core.windows.net/".into();
        assert_eq!(public.identity()?, private.identity()?);
        private.account = "anotheraccount".into();
        assert!(private.validate().is_err());
        assert!(config.endpoint("az:", true).is_err());
        Ok(())
    }
    #[test]
    fn sas_restrictions_connection_strings_and_unsupported_options_fail_closed() -> Result<()> {
        let signature = "do-not-serialize-sas-fixture";
        let text = format!(
            "[sas]\ntype=azureblob\nsas_url=https://fixtureaccount.blob.core.windows.net/first?sv=2025-11-05&sr=c&sp=rl&sig={signature}\nhns=false\n"
        );
        let config = crate::config_ini::load(&text, &BTreeMap::new())?;
        let ep = config.endpoint("sas:first/key", false)?;
        assert!(config.endpoint("sas:second/key", true).is_err());
        assert!(!serde_json::to_string(&config)?.contains(signature));
        let store = config.store(&ep)?;
        assert!(!format!("{store:?}").contains(signature));
        assert!(!format!("{store:?}").contains("SASToken("));
        let rotate = crate::config_ini::load(
            &text.replace(signature, "rotated-private-signature"),
            &BTreeMap::new(),
        )?;
        assert_eq!(config.fingerprint()?, rotate.fingerprint()?);
        let bounded =
            crate::config_ini::load(&text.replace("/first?", "/second?"), &BTreeMap::new())?;
        assert_ne!(config.fingerprint()?, bounded.fingerprint()?);
        let connection = format!(
            "[connection]\ntype=azureblob\nconnection_string=DefaultEndpointsProtocol=http;AccountName={EMULATOR_ACCOUNT};AccountKey={EMULATOR_KEY};BlobEndpoint=http://127.0.0.1:10000/{EMULATOR_ACCOUNT};\n"
        );
        let connection = crate::config_ini::load(&connection, &BTreeMap::new())?;
        assert!(!serde_json::to_string(&connection)?.contains(EMULATOR_KEY));
        assert_eq!(
            connection.identity(&connection.endpoint("connection:first/key", true)?)?,
            "azure|http://127.0.0.1:10000/devstoreaccount1|first"
        );
        for suffix in [
            "env_auth=true\n",
            "hns=true\n",
            "directory_markers=true\n",
            "access_tier=Archive\n",
        ] {
            let unsupported = crate::config_ini::load(&(text.clone() + suffix), &BTreeMap::new())?;
            assert!(unsupported.endpoint("sas:first/key", true).is_err());
        }
        assert!(sas_pairs("sig=one&sig=two").is_err());
        assert!(sas_pairs("sig=hidden&sr=b").is_err());
        assert!(
            sas_url(
                "https://fixtureaccount.blob.core.windows.net/first/blob?sig=hidden&sr=c",
                ""
            )
            .is_err()
        );
        let custom = sas_url("https://custom.example.com/first?sig=hidden&sr=c", "")?;
        assert!(custom.0.is_empty());
        assert_eq!(custom.2.as_deref(), Some("first"));
        Ok(())
    }
    #[tokio::test]
    async fn sas_and_bearer_network_errors_and_debug_do_not_expose_credentials() -> Result<()> {
        use axum::{
            Router,
            extract::{Request, State},
            http::StatusCode,
            routing::get,
        };
        let captured = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let state = captured.clone();
        let app=Router::new().route("/first",get(|State(state):State<Arc<std::sync::Mutex<Vec<String>>>>,request:Request|async move {
            state.lock().unwrap().push(format!("{}|{}",request.uri(),request.headers().get("authorization").map(|h|h.to_str().unwrap()).unwrap_or("")));
            (StatusCode::FORBIDDEN,"<Error><Code>AuthenticationFailed</Code><Message>Fixture rejected credentials</Message></Error>")
        })).with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let secret = "fixture-private-sas-signature";
        let mut config = AzureConfig {
            account: String::new(),
            container: "first".into(),
            endpoint: format!("http://{address}"),
            access_key_env: None,
            sas_token_env: Some("CREDENTIAL".into()),
            bearer_token_env: None,
            anonymous: false,
            allow_http: true,
            sas_container: None,
        };
        let store = config.store("", &|_| Ok(format!("sv=2025-11-05&sr=c&sp=l&sig={secret}")))?;
        let err = store.list(None).try_next().await.unwrap_err();
        assert!(!format!("{err:?} {err} {store:?}").contains(secret));
        assert!(captured.lock().unwrap()[0].contains(secret));
        config.sas_token_env = None;
        config.account = "fixtureaccount".into();
        config.bearer_token_env = Some("CREDENTIAL".into());
        let secret = "fixture-private-bearer";
        let store = config.store("", &|_| Ok(secret.into()))?;
        let err = store.list(None).try_next().await.unwrap_err();
        assert!(!format!("{err:?} {err} {store:?}").contains(secret));
        assert!(
            captured
                .lock()
                .unwrap()
                .iter()
                .any(|line| line.contains(&format!("Bearer {secret}")))
        );
        config.bearer_token_env = None;
        config.access_key_env = Some("CREDENTIAL".into());
        let secret = "invalid-base64-private-key";
        let error = config.store("", &|_| Ok(secret.into())).unwrap_err();
        assert!(!error.to_string().contains(secret));
        assert!(ServiceConfig::AzureBlob(config).validate().is_ok());
        server.abort();
        Ok(())
    }
}
