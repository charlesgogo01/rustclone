//! Native loader for Rclone INI and encrypted configuration files.
//! Credential formats follow upstream fs/config/obscure and crypt.go (MIT).
use crate::{
    native::ServiceConfig,
    storage::{self, Config, Remote},
};
use anyhow::{Context, Result, bail, ensure};
use base64::Engine;
use crypto_secretbox::{
    XSalsa20Poly1305,
    aead::{Aead, KeyInit},
};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fmt};
use unicode_normalization::UnicodeNormalization;

#[derive(Clone, Default)]
pub struct Secrets(BTreeMap<String, String>);
impl fmt::Debug for Secrets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Credentials")
            .field("entries", &self.0.len())
            .finish_non_exhaustive()
    }
}
impl Secrets {
    pub(crate) fn get(&self, name: &str) -> Option<&str> {
        self.0.get(name).map(String::as_str)
    }
    pub(crate) fn insert(&mut self, remote: &str, key: &str, value: String) -> String {
        let name = format!("@rclone/{}/{key}", hex::encode(remote));
        self.0.insert(name.clone(), value);
        name
    }
}
pub(crate) fn s3_name(name: &str, bucket: &str) -> String {
    format!("@ini-s3/{}/{}", hex::encode(name), hex::encode(bucket))
}
pub(crate) fn virtual_s3(name: &str) -> Option<(String, String)> {
    let (name, bucket) = name.strip_prefix("@ini-s3/")?.split_once('/')?;
    let name = String::from_utf8(hex::decode(name).ok()?).ok()?;
    let bucket = String::from_utf8(hex::decode(bucket).ok()?).ok()?;
    storage::validate_key(&bucket, false).ok()?;
    if bucket.contains('/') {
        return None;
    }
    Some((name, bucket))
}

fn decrypt(text: &str, env: &BTreeMap<String, String>) -> Result<String> {
    let mut lines = text.trim_start_matches('\u{feff}').lines();
    let first = lines.by_ref().find(|s| {
        let s = s.trim();
        !s.is_empty() && !s.starts_with(['#', ';'])
    });
    let Some(first) = first else {
        return Ok(text.into());
    };
    if !first.trim().starts_with("RCLONE_ENCRYPT_V") {
        return Ok(text.into());
    }
    ensure!(
        first.trim() == "RCLONE_ENCRYPT_V0:",
        "unsupported Rclone configuration encryption version"
    );
    let password = env
        .get("RCLONE_CONFIG_PASS")
        .context("encrypted configuration requires RCLONE_CONFIG_PASS on this node")?;
    ensure!(!password.trim().is_empty(), "empty configuration password");
    let password: String = password.nfkc().collect();
    let key = Sha256::digest(format!("[{password}][rclone-config]").as_bytes());
    let body = lines.collect::<String>();
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(body)
        .map_err(|_| anyhow::anyhow!("invalid encrypted configuration encoding"))?;
    ensure!(bytes.len() >= 40, "encrypted configuration is too short");
    let plaintext = XSalsa20Poly1305::new(&key)
        .decrypt(bytes[..24].into(), &bytes[24..])
        .map_err(|_| {
            anyhow::anyhow!("configuration authentication failed: wrong password or damaged data")
        })?;
    String::from_utf8(plaintext).map_err(|_| anyhow::anyhow!("configuration is not UTF-8"))
}

type Section = BTreeMap<String, String>;
fn parse(text: &str) -> Result<BTreeMap<String, Section>> {
    let mut sections = BTreeMap::<String, Section>::new();
    let mut section = "DEFAULT".to_string();
    for (number, line) in text.trim_start_matches('\u{feff}').lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || line.starts_with(['#', ';']) {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            section = line[1..line.len() - 1].trim().into();
            ensure!(
                !section.is_empty(),
                "empty INI section at line {}",
                number + 1
            );
            sections.entry(section.clone()).or_default();
            continue;
        }
        let (key_start, quote) = if line.starts_with("\"\"\"") {
            (3, "\"\"\"")
        } else if line.starts_with('"') {
            (1, "\"")
        } else if line.starts_with('`') {
            (1, "`")
        } else {
            (0, "")
        };
        let (key, index) = if quote.is_empty() {
            let index = line
                .find(['=', ':'])
                .filter(|i| *i > 0)
                .with_context(|| format!("invalid INI assignment at line {}", number + 1))?;
            (line[..index].trim(), index)
        } else {
            let end = line[key_start..]
                .find(quote)
                .map(|i| i + key_start)
                .with_context(|| format!("unterminated INI key at line {}", number + 1))?;
            let index = line[end + quote.len()..]
                .find(['=', ':'])
                .map(|i| i + end + quote.len())
                .with_context(|| format!("invalid INI assignment at line {}", number + 1))?;
            (&line[key_start..end], index)
        };
        ensure!(!key.is_empty(), "empty INI key at line {}", number + 1);
        let value = line[index + 1..].trim();
        // goconfig preserves ordinary double/single quotes in values. Only
        // backticks and triple double quotes delimit values in this format.
        let quote = if value.starts_with('`') {
            "`"
        } else if value.starts_with("\"\"\"") {
            "\"\"\""
        } else {
            ""
        };
        let value = if quote.is_empty() {
            value
        } else {
            let end = value[quote.len()..]
                .rfind(quote)
                .map(|i| i + quote.len())
                .with_context(|| format!("unterminated INI value at line {}", number + 1))?;
            &value[quote.len()..end]
        };
        sections
            .entry(section.clone())
            .or_default()
            .insert(key.into(), value.into());
    }
    Ok(sections)
}

struct Values<'a> {
    name: &'a str,
    kind: String,
    section: &'a Section,
    env: &'a BTreeMap<String, String>,
}
impl Values<'_> {
    fn get(&self, key: &str) -> String {
        let remote = self.env.get(&format!(
            "RCLONE_CONFIG_{}_{}",
            self.name.to_uppercase(),
            key.replace('-', "_").to_uppercase()
        ));
        let backend = self.env.get(&format!(
            "RCLONE_{}_{}",
            if self.kind == "google cloud storage" {
                "GCS".to_string()
            } else {
                self.kind.to_uppercase()
            },
            key.replace('-', "_").to_uppercase()
        ));
        // v1.76 also installs backend environment values as flag defaults.
        // Values differing from the backend default therefore precede the
        // remote-specific getter; unchanged defaults fall through to it.
        let selected = if backend.is_some_and(|value| self.global_override(key, value)) {
            backend
        } else {
            remote.or(backend)
        };
        selected
            .or_else(|| self.section.get(key))
            .cloned()
            .unwrap_or_default()
    }
    fn global_override(&self, key: &str, value: &str) -> bool {
        if matches!(
            key,
            "env_auth"
                | "tls"
                | "explicit_tls"
                | "no_check_bucket"
                | "force_path_style"
                | "disable_hashcheck"
                | "use_emulator"
                | "no_check_container"
                | "directory_markers"
                | "anonymous"
                | "bucket_policy_only"
                | "directory_name_encryption"
                | "no_data_encryption"
                | "strict_names"
                | "pass_bad_blocks"
                | "server_side_across_configs"
                | "show_mapping"
        ) {
            let default = matches!(key, "force_path_style" | "directory_name_encryption");
            return match value.to_ascii_lowercase().as_str() {
                "true" | "1" | "t" => !default,
                "false" | "0" | "f" => default,
                _ => true,
            };
        }
        if self.kind == "ftp" && key == "port" {
            return value.parse::<u16>().ok() != Some(21);
        }
        if self.kind == "sftp" && key == "port" {
            return value.parse::<u16>().ok() != Some(22);
        }
        if self.kind == "ftp" && key == "user" {
            return self.env.get("USER").is_none_or(|default| value != default);
        }
        if self.kind == "webdav" && key == "encoding" {
            return !matches!(value.to_ascii_lowercase().as_str(), "" | "none" | "0");
        }
        if self.kind == "crypt" {
            let default = match key {
                "filename_encryption" => Some("standard"),
                "filename_encoding" => Some("base32"),
                "suffix" => Some(".bin"),
                _ => None,
            };
            if let Some(default) = default {
                return value != default;
            }
        }
        !value.is_empty()
    }
    fn boolean(&self, key: &str, default: bool) -> Result<bool> {
        match self.get(key).to_ascii_lowercase().as_str() {
            "" => Ok(default),
            "true" | "1" | "t" => Ok(true),
            "false" | "0" | "f" => Ok(false),
            _ => bail!("invalid boolean for option {key}"),
        }
    }
    fn supported(&self, keys: &[&str]) -> Result<()> {
        for key in self.section.keys() {
            ensure!(
                keys.contains(&key.as_str()) || self.get(key).is_empty(),
                "unsupported native option {key}"
            );
        }
        let prefixes = [
            format!("RCLONE_CONFIG_{}_", self.name.to_uppercase()),
            format!("RCLONE_{}_", self.kind.to_uppercase()),
        ];
        for (name, value) in self.env {
            for prefix in &prefixes {
                if let Some(key) = name.strip_prefix(prefix) {
                    ensure!(
                        value.is_empty() || keys.iter().any(|k| k.to_uppercase() == key),
                        "unsupported native environment option {key}"
                    );
                }
            }
        }
        Ok(())
    }
    fn encoding(&self, default: &str) -> Result<()> {
        let value = self.get("encoding");
        let value = if value.is_empty() {
            default
        } else {
            value.as_str()
        };
        ensure!(
            matches!(value.to_ascii_lowercase().as_str(), "none" | "raw"),
            "this native INI adapter currently requires encoding=None or Raw"
        );
        Ok(())
    }
}

pub fn load(text: &str, env: &BTreeMap<String, String>) -> Result<Config> {
    let plaintext = decrypt(text, env)?;
    let sections = parse(&plaintext)?;
    let mut config = Config::default();
    for line in plaintext
        .trim_start_matches('\u{feff}')
        .lines()
        .map(str::trim)
    {
        if line.starts_with('[') && line.ends_with(']') {
            let name = line[1..line.len() - 1].trim();
            if name != "DEFAULT" && !config.remote_order.iter().any(|n| n == name) {
                config.remote_order.push(name.into());
            }
        }
    }
    for (name, section) in sections {
        if name == "DEFAULT" {
            ensure!(section.is_empty(), "top-level INI options are unsupported");
            continue;
        }
        ensure!(!name.contains(['/', ':', '\0']), "invalid INI remote name");
        let kind = env
            .get(&format!("RCLONE_CONFIG_{}_TYPE", name.to_uppercase()))
            .or_else(|| section.get("type"))
            .cloned()
            .unwrap_or_default();
        let v = Values {
            name: &name,
            kind: kind.clone(),
            section: &section,
            env,
        };
        let result = (|| -> Result<()> {
            match kind.as_str() {
                "local" => {
                    v.supported(&["type", "description", "encoding"])?;
                    v.encoding("None")?;
                    config.aliases.insert(name.clone(), String::new());
                }
                "alias" => {
                    v.supported(&["type", "description", "remote"])?;
                    let remote = v.get("remote");
                    ensure!(!remote.is_empty(), "alias requires remote");
                    if let Some((name, root)) =
                        remote.split_once(':').filter(|(n, _)| !n.contains('/'))
                    {
                        ensure!(
                            !name.is_empty()
                                && !name.contains([',', '='])
                                && !root.starts_with("//"),
                            "alias connection strings and URL targets are not supported natively"
                        );
                    }
                    config.aliases.insert(name.clone(), remote);
                }
                "s3" => {
                    v.supported(&[
                        "type",
                        "description",
                        "provider",
                        "region",
                        "endpoint",
                        "env_auth",
                        "access_key_id",
                        "secret_access_key",
                        "session_token",
                        "force_path_style",
                        "no_check_bucket",
                        "encoding",
                    ])?;
                    // Rclone S3's default encoding is transparent for the native
                    // safe UTF-8 path subset; custom encodings are explicit.
                    let encoding = v.get("encoding");
                    if !encoding.is_empty() {
                        v.encoding("None")?;
                    }
                    let endpoint = v.get("endpoint");
                    let provider = v.get("provider");
                    ensure!(
                        endpoint.is_empty()
                            || reqwest::Url::parse(&endpoint).is_ok_and(|u| matches!(
                                u.scheme(),
                                "https" | "http"
                            ) && u
                                .host_str()
                                .is_some()
                                && u.username().is_empty()
                                && u.password().is_none()
                                && u.path() == "/"
                                && u.query().is_none()
                                && u.fragment().is_none()),
                        "invalid S3 endpoint"
                    );
                    ensure!(
                        !endpoint.is_empty() || provider.is_empty() || provider == "AWS",
                        "this S3 provider requires an explicit endpoint"
                    );
                    let endpoint = (!endpoint.is_empty()).then_some(endpoint);
                    let region = v.get("region");
                    let region = if region.is_empty() {
                        "us-east-1".into()
                    } else {
                        region
                    };
                    let is_tos = endpoint.as_ref().is_some_and(|e| {
                        reqwest::Url::parse(e)
                            .ok()
                            .and_then(|u| u.host_str().map(|h| h.starts_with("tos-s3-")))
                            .unwrap_or(false)
                    });
                    let access = v.get("access_key_id");
                    let secret = v.get("secret_access_key");
                    let token = v.get("session_token");
                    ensure!(
                        access.is_empty() == secret.is_empty(),
                        "S3 access and secret keys must both be present or absent"
                    );
                    let unsigned = access.is_empty() && !v.boolean("env_auth", false)?;
                    let (access_key_env, secret_key_env) = if access.is_empty() {
                        (None, None)
                    } else {
                        (
                            Some(config.credentials.insert(&name, "access_key", access)),
                            Some(config.credentials.insert(&name, "secret_key", secret)),
                        )
                    };
                    let session_token_env = (!token.is_empty())
                        .then(|| config.credentials.insert(&name, "session_token", token));
                    let virtual_hosted = is_tos || !v.boolean("force_path_style", true)?;
                    v.boolean("no_check_bucket", false)?;
                    config.rclone_s3.insert(
                        name.clone(),
                        Remote {
                            unsigned,
                            kind: if is_tos {
                                "tos"
                            } else if provider == "HuaweiOBS" {
                                "obs"
                            } else {
                                "s3"
                            }
                            .into(),
                            bucket: String::new(),
                            region,
                            allow_http: endpoint.as_ref().is_some_and(|e| e.starts_with("http://")),
                            endpoint,
                            access_key_env,
                            secret_key_env,
                            session_token_env,
                            virtual_hosted,
                        },
                    );
                }
                "crypt" => {
                    v.supported(&[
                        "type",
                        "description",
                        "remote",
                        "password",
                        "password2",
                        "filename_encryption",
                        "filename_encoding",
                        "directory_name_encryption",
                        "suffix",
                        "no_data_encryption",
                        "strict_names",
                        "pass_bad_blocks",
                        "server_side_across_configs",
                        "show_mapping",
                    ])?;
                    ensure!(
                        !v.boolean("pass_bad_blocks", false)?
                            && !v.boolean("server_side_across_configs", false)?
                            && !v.boolean("show_mapping", false)?,
                        "unsupported native crypt recovery or server-side mapping option"
                    );
                    ensure!(
                        !v.get("password").is_empty(),
                        "crypt password is not configured"
                    );
                    let password = reveal(&v.get("password"))?;
                    let salt = reveal(&v.get("password2"))?;
                    let value = |key, default: &str| {
                        let s = v.get(key);
                        if s.is_empty() { default.to_string() } else { s }
                    };
                    let suffix = value("suffix", ".bin");
                    let spec = crate::crypt::CryptConfig {
                        remote: v.get("remote"),
                        password_env: config.credentials.insert(&name, "crypt_password", password),
                        salt_env: (!salt.is_empty())
                            .then(|| config.credentials.insert(&name, "crypt_salt", salt)),
                        filename_encryption: value("filename_encryption", "standard")
                            .to_ascii_lowercase(),
                        filename_encoding: value("filename_encoding", "base32")
                            .to_ascii_lowercase(),
                        directory_name_encryption: v.boolean("directory_name_encryption", true)?,
                        suffix: if suffix.eq_ignore_ascii_case("none") {
                            String::new()
                        } else if suffix.starts_with('.') {
                            suffix
                        } else {
                            format!(".{suffix}")
                        },
                        no_data_encryption: v.boolean("no_data_encryption", false)?,
                        strict_names: v.boolean("strict_names", false)?,
                    };
                    spec.validate()?;
                    config.crypts.insert(name.clone(), spec);
                }
                "webdav" => {
                    v.supported(&[
                        "type",
                        "description",
                        "url",
                        "vendor",
                        "user",
                        "pass",
                        "bearer_token",
                        "encoding",
                    ])?;
                    let encoding = v.get("encoding");
                    if !encoding.is_empty() {
                        v.encoding("None")?;
                    }
                    ensure!(
                        matches!(
                            v.get("vendor").as_str(),
                            "" | "other" | "nextcloud" | "owncloud"
                        ),
                        "unsupported native WebDAV vendor/authentication mode"
                    );
                    let user = v.get("user");
                    let pass = reveal(&v.get("pass"))?;
                    let token = v.get("bearer_token");
                    let account = hex::encode(Sha256::digest(user.as_bytes()));
                    let (username_env, password_env) = if user.is_empty() && pass.is_empty() {
                        (None, None)
                    } else {
                        (
                            Some(config.credentials.insert(&name, "username", user)),
                            Some(config.credentials.insert(&name, "password", pass)),
                        )
                    };
                    let bearer_token_env = (!token.is_empty())
                        .then(|| config.credentials.insert(&name, "bearer_token", token));
                    let endpoint = v.get("url");
                    let service = ServiceConfig::Webdav {
                        allow_http: endpoint.starts_with("http://"),
                        endpoint,
                        username_env,
                        password_env,
                        bearer_token_env,
                    };
                    service
                        .validate()
                        .map_err(|_| anyhow::anyhow!("invalid WebDAV connection settings"))?;
                    config.connection_accounts.insert(name.clone(), account);
                    config.services.insert(name.clone(), service);
                }
                "ftp" => {
                    v.supported(&[
                        "type",
                        "description",
                        "host",
                        "user",
                        "port",
                        "pass",
                        "tls",
                        "explicit_tls",
                        "encoding",
                    ])?;
                    v.encoding("Display,RightSpace")?;
                    ensure!(
                        !v.boolean("tls", false)?,
                        "implicit FTPS is not implemented natively"
                    );
                    let port = v.get("port");
                    let port = if port.is_empty() {
                        21
                    } else {
                        port.parse::<u16>()
                            .map_err(|_| anyhow::anyhow!("invalid FTP port"))?
                    };
                    let secure = v.boolean("explicit_tls", false)?;
                    let host = v.get("host");
                    ensure!(
                        !host.is_empty() && !host.contains(['/', '@', '?', '#']),
                        "invalid FTP host"
                    );
                    let endpoint =
                        format!("{}://{host}:{port}", if secure { "ftps" } else { "ftp" });
                    let user = v.get("user");
                    let account = hex::encode(Sha256::digest(user.as_bytes()));
                    let username_env = config.credentials.insert(&name, "username", user);
                    let password_env =
                        config
                            .credentials
                            .insert(&name, "password", reveal(&v.get("pass"))?);
                    let service = ServiceConfig::Ftp {
                        endpoint,
                        username_env,
                        password_env,
                        allow_plaintext: !secure,
                    };
                    service
                        .validate()
                        .map_err(|_| anyhow::anyhow!("invalid FTP connection settings"))?;
                    config.connection_accounts.insert(name.clone(), account);
                    config.services.insert(name.clone(), service);
                }
                "sftp" => {
                    v.supported(&[
                        "type",
                        "description",
                        "host",
                        "port",
                        "user",
                        "pass",
                        "key_file",
                        "key_pem",
                        "key_file_pass",
                        "known_hosts_file",
                        "host_keys",
                        "encoding",
                        "disable_hashcheck",
                        "shell_type",
                    ])?;
                    let encoding = v.get("encoding");
                    if !encoding.is_empty() {
                        v.encoding("None")?;
                    }
                    v.boolean("disable_hashcheck", false)?;
                    ensure!(
                        matches!(v.get("shell_type").as_str(), "" | "none"),
                        "SFTP remote shell commands are not implemented natively"
                    );
                    let host = v.get("host");
                    ensure!(
                        !host.is_empty() && !host.contains(['/', '@', '?', '#']),
                        "invalid SFTP host"
                    );
                    let port = v.get("port");
                    let port = if port.is_empty() {
                        22
                    } else {
                        port.parse::<u16>()
                            .map_err(|_| anyhow::anyhow!("invalid SFTP port"))?
                    };
                    let user = v.get("user");
                    let account = hex::encode(Sha256::digest(user.as_bytes()));
                    let username_env = config.credentials.insert(&name, "username", user);
                    let pass = reveal(&v.get("pass"))?;
                    let password_env = (!pass.is_empty())
                        .then(|| config.credentials.insert(&name, "password", pass));
                    let pem = v.get("key_pem");
                    let pem = if pem.is_empty() {
                        pem
                    } else {
                        serde_json::from_str::<String>(&format!("\"{pem}\""))
                            .map_err(|_| anyhow::anyhow!("invalid escaped SFTP key_pem"))?
                    };
                    let private_key_env = (!pem.is_empty())
                        .then(|| config.credentials.insert(&name, "private_key", pem));
                    let file = v.get("key_file");
                    let private_key_file =
                        (private_key_env.is_none() && !file.is_empty()).then_some(file);
                    let passphrase = reveal(&v.get("key_file_pass"))?;
                    let key_passphrase_env = (!passphrase.is_empty()).then(|| {
                        config
                            .credentials
                            .insert(&name, "key_passphrase", passphrase)
                    });
                    let known = v.get("known_hosts_file");
                    ensure!(
                        known != "none",
                        "SFTP host key verification cannot be disabled natively"
                    );
                    let service = ServiceConfig::Sftp {
                        endpoint: format!("sftp://{host}:{port}"),
                        username_env,
                        password_env,
                        private_key_file,
                        private_key_env,
                        key_passphrase_env,
                        known_hosts_file: (!known.is_empty()).then_some(known),
                        host_keys: v
                            .get("host_keys")
                            .split(',')
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(str::to_owned)
                            .collect(),
                        home_relative: true,
                    };
                    service.validate().map_err(|_| anyhow::anyhow!("invalid or unsupported SFTP connection settings (authentication and trusted host keys required)"))?;
                    config.connection_accounts.insert(name.clone(), account);
                    config.services.insert(name.clone(), service);
                }
                "google cloud storage" => {
                    let keys = [
                        "type",
                        "description",
                        "project_number",
                        "service_account_file",
                        "service_account_credentials",
                        "access_token",
                        "anonymous",
                        "env_auth",
                        "endpoint",
                        "encoding",
                        "no_check_bucket",
                        "directory_markers",
                        "bucket_policy_only",
                        "object_acl",
                        "storage_class",
                    ];
                    v.supported(&keys)?;
                    let values = keys
                        .into_iter()
                        .map(|key| (key.to_string(), v.get(key)))
                        .collect();
                    let gcs = crate::gcs::from_ini(&name, &values, &mut config.credentials)?;
                    config.rclone_gcs.insert(name.clone(), gcs);
                }
                "azureblob" => {
                    let keys = [
                        "type",
                        "description",
                        "account",
                        "key",
                        "sas_url",
                        "connection_string",
                        "env_auth",
                        "use_emulator",
                        "endpoint",
                        "encoding",
                        "no_check_container",
                        "hns",
                        "directory_markers",
                    ];
                    v.supported(&keys)?;
                    if !v.get("encoding").is_empty() {
                        v.encoding("None")?;
                    }
                    let values = keys
                        .into_iter()
                        .map(|key| (key.to_string(), v.get(key)))
                        .collect();
                    let azure = crate::azure::from_rclone(&name, &values, &mut config.credentials)?;
                    config.rclone_azure.insert(name.clone(), azure);
                }
                _ => bail!("backend type has not been rewritten natively"),
            }
            Ok(())
        })();
        if let Err(error) = result {
            config.remotes.remove(&name);
            config.services.remove(&name);
            config.aliases.remove(&name);
            config.rclone_s3.remove(&name);
            config.rclone_azure.remove(&name);
            config.rclone_gcs.remove(&name);
            config.crypts.remove(&name);
            config.unsupported_remotes.insert(name, error.to_string());
        }
    }
    Ok(config)
}

const OBSCURE_KEY: [u8; 32] = [
    0x9c, 0x93, 0x5b, 0x48, 0x73, 0x0a, 0x55, 0x4d, 0x6b, 0xfd, 0x7c, 0x63, 0xc8, 0x86, 0xa9, 0x2b,
    0xd3, 0x90, 0x19, 0x8e, 0xb8, 0x12, 0x8a, 0xfb, 0xf4, 0xde, 0x16, 0x2b, 0x8b, 0x95, 0xf6, 0x38,
];
pub(crate) fn obscure(value: &str) -> String {
    use ctr::cipher::{KeyIvInit, StreamCipher};
    let iv = *uuid::Uuid::new_v4().as_bytes();
    let mut bytes = value.as_bytes().to_vec();
    ctr::Ctr128BE::<aes::Aes256>::new(&OBSCURE_KEY.into(), &iv.into()).apply_keystream(&mut bytes);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode([iv.as_slice(), &bytes].concat())
}
pub(crate) fn reveal(value: &str) -> Result<String> {
    if value.is_empty() {
        return Ok(String::new());
    }
    use ctr::cipher::{KeyIvInit, StreamCipher};
    let mut bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(value)
        .map_err(|_| anyhow::anyhow!("invalid obscured password encoding"))?;
    ensure!(bytes.len() >= 16, "obscured password is too short");
    let (iv, body) = bytes.split_at_mut(16);
    ctr::Ctr128BE::<aes::Aes256>::new(&OBSCURE_KEY.into(), (&*iv).into()).apply_keystream(body);
    String::from_utf8(body.to_vec()).map_err(|_| anyhow::anyhow!("decoded password is not UTF-8"))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn credentials_never_serialize_and_bucket_names_define_identity() -> Result<()> {
        let text = "[cloud]\ntype=s3\nprovider=Other\nendpoint=https://objects.example.com\naccess_key_id=actual-test-access\nsecret_access_key=actual-test-secret\n[alias]\ntype=alias\nremote=cloud:bucket/sub\n";
        let cfg = load(text, &BTreeMap::new())?;
        let json = serde_json::to_string(&cfg)?;
        let debug = format!("{cfg:?}");
        for secret in ["actual-test-access", "actual-test-secret"] {
            assert!(!json.contains(secret));
            assert!(!debug.contains(secret));
        }
        let a = cfg.endpoint("cloud:bucket/sub", false)?;
        let b = cfg.endpoint("alias:", false)?;
        assert_eq!(a, b);
        assert!(cfg.endpoints_overlap(&a, &b)?);
        assert!(!cfg.endpoints_overlap(&a, &cfg.endpoint("cloud:other/sub", false)?)?);
        let rotated = load(
            &text.replace("actual-test-secret", "rotated-test-secret"),
            &BTreeMap::new(),
        )?;
        assert_eq!(cfg.fingerprint()?, rotated.fingerprint()?);
        assert_eq!(reveal(&obscure("密 码;#"))?, "密 码;#");
        Ok(())
    }
    #[test]
    fn parser_values_and_unknown_options_fail_closed_without_echoing_secrets() -> Result<()> {
        let cfg = load(
            "\u{feff}[disk]\ntype:local\n[bad]\ntype=s3\nsecret_access_key=do-not-print-this\nserver_side_encryption=aws:kms\n",
            &BTreeMap::new(),
        )?;
        let error = cfg.endpoint("bad:bucket/x", true).unwrap_err().to_string();
        assert!(!error.contains("do-not-print-this"));
        assert!(error.contains("unsupported"));
        let sections = parse("[x]\nkey = ` spaces #; `\nquoted = \"literal\"\n")?;
        assert_eq!(sections["x"]["key"], " spaces #; ");
        assert_eq!(sections["x"]["quoted"], "\"literal\"");
        assert!(parse("[x]\nsecret-without-assignment").is_err());
        Ok(())
    }
    #[test]
    fn username_changes_identity_but_password_rotation_does_not() -> Result<()> {
        let a = format!(
            "[dav]\ntype=webdav\nurl=https://example.com/dav\nuser=user-a\npass={}\n",
            obscure("credential-fixture-123")
        );
        let b = a.replace("user-a", "user-b");
        let c = format!(
            "[dav]\ntype=webdav\nurl=https://example.com/dav\nuser=user-a\npass={}\n",
            obscure("rotated-fixture-456")
        );
        let a = load(&a, &BTreeMap::new())?;
        let b = load(&b, &BTreeMap::new())?;
        let c = load(&c, &BTreeMap::new())?;
        assert!(a.unsupported_remotes.is_empty());
        assert_eq!(a.fingerprint()?, c.fingerprint()?);
        assert_ne!(a.fingerprint()?, b.fingerprint()?);
        assert!(!format!("{a:?}").contains("credential-fixture-123"));
        Ok(())
    }
    #[test]
    fn native_toml_filenames_and_ini_names_do_not_confuse_format_detection() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("native.conf");
        std::fs::write(&path, "[aliases]\nlocal = '/tmp'\n")?;
        assert_eq!(Config::load(Some(&path))?.aliases["local"], "/tmp");
        std::fs::write(
            &path,
            "[crypts.vault]\nremote='local'\npassword_env='PW'\nunknown_option=true\n",
        )?;
        assert!(Config::load(Some(&path)).is_err());
        std::fs::write(&path, "[services.dav]\ntype=local\n")?;
        assert!(
            Config::load(Some(&path))?
                .aliases
                .contains_key("services.dav")
        );
        Ok(())
    }
}
