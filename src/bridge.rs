//! Optional migration adapter. Transfer semantics here are provided by upstream rclone.
use crate::{
    model::*,
    storage::{self, Config},
};
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    process::{Output, Stdio},
};
use tokio::{io::AsyncReadExt, process::Command};

pub(crate) fn join(root: &str, suffix: &str) -> String {
    if suffix.is_empty() {
        root.into()
    } else if root.ends_with(':') {
        format!("{root}{suffix}")
    } else {
        format!("{}/{suffix}", root.trim_end_matches('/'))
    }
}

fn command(config: &Config, endpoint: &Endpoint, label: &str) -> Result<(Command, String)> {
    let mut cmd =
        Command::new(std::env::var("RUSTCLONE_RCLONE_BIN").unwrap_or_else(|_| "rclone".into()));
    cmd.kill_on_drop(true);
    if let Some(path) = &config.rclone_config {
        cmd.arg("--config").arg(path);
    }
    let path = resolve(config, endpoint, label, &mut cmd)?;
    Ok((cmd, path))
}

fn resolve(config: &Config, endpoint: &Endpoint, label: &str, cmd: &mut Command) -> Result<String> {
    let Some(name) = &endpoint.remote else {
        return Ok(endpoint.root.clone());
    };
    if let Some(bridge) = config.bridges.get(name) {
        return Ok(join(&bridge.path, &endpoint.root));
    }
    if let Some((spec, base)) = crate::crypt::definition(config, name)? {
        let underlying = resolve(config, &base, &format!("{label}_crypt"), cmd)?;
        let prefix = format!("RCLONE_CONFIG_{}_", label.to_uppercase());
        cmd.env(format!("{prefix}TYPE"), "crypt")
            .env(format!("{prefix}REMOTE"), underlying)
            .env(
                format!("{prefix}PASSWORD"),
                crate::config_ini::obscure(&config.env(&spec.password_env)?),
            )
            .env(
                format!("{prefix}FILENAME_ENCRYPTION"),
                &spec.filename_encryption,
            )
            .env(
                format!("{prefix}FILENAME_ENCODING"),
                &spec.filename_encoding,
            )
            .env(
                format!("{prefix}DIRECTORY_NAME_ENCRYPTION"),
                spec.directory_name_encryption.to_string(),
            )
            .env(
                format!("{prefix}NO_DATA_ENCRYPTION"),
                spec.no_data_encryption.to_string(),
            )
            .env(
                format!("{prefix}STRICT_NAMES"),
                spec.strict_names.to_string(),
            )
            .env(
                format!("{prefix}SUFFIX"),
                if spec.suffix.is_empty() {
                    "none"
                } else {
                    &spec.suffix
                },
            );
        if let Some(salt) = &spec.salt_env {
            cmd.env(
                format!("{prefix}PASSWORD2"),
                crate::config_ini::obscure(&config.env(salt)?),
            );
        }
        return Ok(format!("{label}:{}", endpoint.root));
    }
    let converted;
    let loaded;
    let remote = if let Some(service) = config.service(name) {
        service.validate()?;
        let prefix = format!("RCLONE_CONFIG_{}_", label.to_uppercase());
        match &service {
            crate::native::ServiceConfig::Gcs(gcs) => {
                let url = gcs.validate()?;
                cmd.env(format!("{prefix}TYPE"), "google cloud storage")
                    .env(
                        format!("{prefix}ENDPOINT"),
                        format!("{}storage/v1/", url.as_str()),
                    )
                    .env(format!("{prefix}ENCODING"), "None")
                    .env(
                        format!("{prefix}BUCKET_POLICY_ONLY"),
                        gcs.bucket_policy_only.to_string(),
                    )
                    .env(format!("{prefix}OBJECT_ACL"), &gcs.object_acl)
                    .env(format!("{prefix}NO_CHECK_BUCKET"), "true");
                if gcs.anonymous {
                    cmd.env(format!("{prefix}ANONYMOUS"), "true");
                }
                if let Some(name) = &gcs.service_account_env {
                    cmd.env(
                        format!("{prefix}SERVICE_ACCOUNT_CREDENTIALS"),
                        config.env(name)?,
                    );
                }
                if let Some(path) = &gcs.service_account_file {
                    cmd.env(format!("{prefix}SERVICE_ACCOUNT_FILE"), path);
                }
                if let Some(name) = &gcs.bearer_token_env {
                    cmd.env(format!("{prefix}ACCESS_TOKEN"), config.env(name)?);
                }
                if let Some(class) = &gcs.storage_class {
                    cmd.env(format!("{prefix}STORAGE_CLASS"), class);
                }
                return Ok(format!(
                    "{label}:{}{}",
                    gcs.bucket,
                    if endpoint.root.is_empty() {
                        String::new()
                    } else {
                        format!("/{}", endpoint.root)
                    }
                ));
            }
            crate::native::ServiceConfig::AzureBlob(azure) => {
                let azure_url = azure.validate()?;
                cmd.env(format!("{prefix}TYPE"), "azureblob")
                    .env(format!("{prefix}ACCOUNT"), &azure.account)
                    .env(
                        format!("{prefix}ENDPOINT"),
                        azure_url.as_str().trim_end_matches('/'),
                    )
                    .env(format!("{prefix}ENCODING"), "None")
                    .env(format!("{prefix}HNS"), "false")
                    .env(format!("{prefix}NO_CHECK_CONTAINER"), "true");
                if let Some(name) = &azure.access_key_env {
                    cmd.env(format!("{prefix}KEY"), config.env(name)?);
                }
                if let Some(name) = &azure.sas_token_env {
                    let mut sas = azure_url.clone();
                    sas.path_segments_mut()
                        .map_err(|_| anyhow::anyhow!("invalid Azure endpoint"))?
                        .pop_if_empty()
                        .push(&azure.container);
                    sas.set_query(Some(config.env(name)?.trim_start_matches('?')));
                    cmd.env(format!("{prefix}SAS_URL"), sas.as_str());
                }
                ensure!(
                    azure.bearer_token_env.is_none(),
                    "static Azure bearer tokens cannot be translated to the optional Rclone bridge"
                );
                return Ok(format!(
                    "{label}:{}{}",
                    azure.container,
                    if endpoint.root.is_empty() {
                        String::new()
                    } else {
                        format!("/{}", endpoint.root)
                    }
                ));
            }
            crate::native::ServiceConfig::Sftp {
                username_env,
                password_env,
                private_key_file,
                private_key_env,
                key_passphrase_env,
                known_hosts_file,
                host_keys,
                home_relative,
                ..
            } => {
                let url = service.validate()?;
                cmd.env(format!("{prefix}TYPE"), "sftp")
                    .env(
                        format!("{prefix}HOST"),
                        url.host_str().unwrap().trim_matches(['[', ']']),
                    )
                    .env(
                        format!("{prefix}PORT"),
                        url.port().unwrap_or(22).to_string(),
                    )
                    .env(format!("{prefix}USER"), config.env(username_env)?)
                    .env(format!("{prefix}ENCODING"), "None")
                    .env(format!("{prefix}DISABLE_HASHCHECK"), "true");
                if let Some(name) = password_env {
                    cmd.env(
                        format!("{prefix}PASS"),
                        crate::config_ini::obscure(&config.env(name)?),
                    );
                }
                if let Some(path) = private_key_file {
                    cmd.env(format!("{prefix}KEY_FILE"), path);
                }
                if let Some(name) = private_key_env {
                    cmd.env(format!("{prefix}KEY_PEM"), config.env(name)?);
                }
                if let Some(name) = key_passphrase_env {
                    cmd.env(
                        format!("{prefix}KEY_FILE_PASS"),
                        crate::config_ini::obscure(&config.env(name)?),
                    );
                }
                if let Some(path) = known_hosts_file {
                    cmd.env(format!("{prefix}KNOWN_HOSTS_FILE"), path);
                }
                if !host_keys.is_empty() {
                    cmd.env(format!("{prefix}HOST_KEYS"), host_keys.join(","));
                }
                let root = service.scope_root(&endpoint.root)?;
                return Ok(format!(
                    "{label}:{}{root}",
                    if *home_relative { "" } else { "/" }
                ));
            }
            crate::native::ServiceConfig::Ftp {
                username_env,
                password_env,
                ..
            } => {
                let url = service.validate()?;
                cmd.env(format!("{prefix}TYPE"), "ftp")
                    // Native paths are raw. Upstream's default RightSpace encoding
                    // would look for a different filename when mixing adapters.
                    .env(format!("{prefix}ENCODING"), "None")
                    .env(format!("{prefix}HOST"), url.host_str().unwrap())
                    .env(
                        format!("{prefix}PORT"),
                        url.port().unwrap_or(21).to_string(),
                    )
                    .env(format!("{prefix}USER"), config.env(username_env)?)
                    .env(
                        format!("{prefix}PASS"),
                        crate::config_ini::obscure(&config.env(password_env)?),
                    )
                    .env(
                        format!("{prefix}EXPLICIT_TLS"),
                        if url.scheme() == "ftps" {
                            "true"
                        } else {
                            "false"
                        },
                    );
                return Ok(format!("{label}:/{}", service.scope_root(&endpoint.root)?));
            }
            crate::native::ServiceConfig::Webdav {
                endpoint: base,
                username_env,
                password_env,
                bearer_token_env,
                ..
            } => {
                cmd.env(format!("{prefix}TYPE"), "webdav")
                    .env(format!("{prefix}URL"), base)
                    .env(format!("{prefix}VENDOR"), "other");
                if let (Some(user), Some(pass)) = (username_env, password_env) {
                    cmd.env(format!("{prefix}USER"), config.env(user)?).env(
                        format!("{prefix}PASS"),
                        crate::config_ini::obscure(&config.env(pass)?),
                    );
                }
                if let Some(token) = bearer_token_env {
                    cmd.env(format!("{prefix}BEARER_TOKEN"), config.env(token)?);
                }
                return Ok(format!("{label}:{}", endpoint.root));
            }
            crate::native::ServiceConfig::TosNative {
                endpoint: base,
                bucket,
                region,
                access_key_env,
                secret_key_env,
                session_token_env,
            } => {
                let mut url = reqwest::Url::parse(base)?;
                let host = url
                    .host_str()
                    .context("missing TOS host")?
                    .replacen("tos-", "tos-s3-", 1);
                url.set_host(Some(&host))?;
                converted = crate::storage::Remote {
                    unsigned: false,
                    kind: "tos".into(),
                    bucket: bucket.clone(),
                    region: region.clone(),
                    endpoint: Some(url.to_string()),
                    access_key_env: Some(access_key_env.clone()),
                    secret_key_env: Some(secret_key_env.clone()),
                    session_token_env: session_token_env.clone(),
                    virtual_hosted: true,
                    allow_http: false,
                };
                &converted
            }
        }
    } else {
        loaded = config.remote(name)?;
        &loaded
    };
    // Validate native configuration using the same TOS endpoint and TLS rules.
    let _ = config.store(endpoint)?;
    let prefix = format!("RCLONE_CONFIG_{}_", label.to_uppercase());
    for (key, value) in [
        ("TYPE", "s3"),
        (
            "PROVIDER",
            if remote.kind == "obs" {
                "HuaweiOBS"
            } else {
                "Other"
            },
        ),
        ("NO_CHECK_BUCKET", "true"),
        ("LIST_VERSION", if remote.kind == "obs" { "1" } else { "2" }),
    ] {
        cmd.env(format!("{prefix}{key}"), value);
    }
    if remote.kind == "obs" {
        cmd.env(format!("{prefix}USE_UNSIGNED_PAYLOAD"), "true");
        cmd.env(format!("{prefix}ENDPOINT"), crate::obs::origin(remote));
    }
    cmd.env(format!("{prefix}REGION"), &remote.region);
    cmd.env(
        format!("{prefix}FORCE_PATH_STYLE"),
        if remote.kind == "tos" || remote.virtual_hosted {
            "false"
        } else {
            "true"
        },
    );
    if let Some(endpoint) = &remote.endpoint {
        cmd.env(format!("{prefix}ENDPOINT"), endpoint);
    }
    let access = remote
        .access_key_env
        .as_deref()
        .unwrap_or("AWS_ACCESS_KEY_ID");
    let secret = remote
        .secret_key_env
        .as_deref()
        .unwrap_or("AWS_SECRET_ACCESS_KEY");
    if remote.unsigned {
        cmd.env(format!("{prefix}ACCESS_KEY_ID"), "")
            .env(format!("{prefix}SECRET_ACCESS_KEY"), "")
            .env(format!("{prefix}SESSION_TOKEN"), "")
            .env(format!("{prefix}ENV_AUTH"), "false");
    } else if let (Ok(access), Ok(secret)) = (config.env(access), config.env(secret)) {
        cmd.env(format!("{prefix}ACCESS_KEY_ID"), access)
            .env(format!("{prefix}SECRET_ACCESS_KEY"), secret)
            .env(format!("{prefix}ENV_AUTH"), "false");
    } else {
        cmd.env(format!("{prefix}ENV_AUTH"), "true");
    }
    if !remote.unsigned
        && let Ok(token) = config.env(
            remote
                .session_token_env
                .as_deref()
                .unwrap_or("AWS_SESSION_TOKEN"),
        )
    {
        cmd.env(format!("{prefix}SESSION_TOKEN"), token);
    }
    Ok(join(&format!("{label}:{}", remote.bucket), &endpoint.root))
}

fn checked(output: Output) -> Result<Vec<u8>> {
    ensure!(
        output.status.success(),
        "rclone bridge failed ({}): {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
            .chars()
            .take(2048)
            .collect::<String>()
    );
    Ok(output.stdout)
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Item {
    path: String,
    size: i64,
    mod_time: String,
    #[serde(default)]
    is_dir: bool,
    #[serde(default)]
    hashes: BTreeMap<String, String>,
}
impl Item {
    fn snapshot(self) -> Result<Snapshot> {
        storage::validate_key(&self.path, false)?;
        ensure!(
            !self.path.contains(['\n', '\r']),
            "bridge cannot represent newline-containing keys"
        );
        ensure!(self.size >= 0, "bridge requires known object size");
        Ok(Snapshot {
            key: self.path,
            size: self.size as u64,
            modified: self.mod_time,
            etag: if self.hashes.is_empty() {
                None
            } else {
                Some(serde_json::to_string(&self.hashes)?)
            },
            version: None,
        })
    }
}

pub async fn list(config: &Config, ep: &Endpoint) -> Result<Vec<Snapshot>> {
    list_impl(config, ep, false).await
}

pub async fn list_destination(config: &Config, ep: &Endpoint) -> Result<Vec<Snapshot>> {
    list_impl(config, ep, true).await
}

async fn list_impl(config: &Config, ep: &Endpoint, allow_missing: bool) -> Result<Vec<Snapshot>> {
    if ep.remote.is_none() && !std::path::Path::new(&ep.root).exists() {
        return Ok(vec![]);
    }
    let (mut cmd, path) = command(config, ep, "rustclone_list")?;
    cmd.args(["lsjson", &path, "--recursive", "--files-only"]);
    if !config.transfer.active() {
        cmd.arg("--hash");
    }
    let result = cmd
        .output()
        .await
        .context("install rclone or set RUSTCLONE_RCLONE_BIN")?;
    if allow_missing && result.status.code() == Some(3) {
        return Ok(vec![]);
    }
    let output = checked(result)?;
    let items: Vec<Item> = serde_json::from_slice(&output)?;
    let mut snapshots: Vec<_> = items
        .into_iter()
        .map(Item::snapshot)
        .collect::<Result<_>>()?;
    snapshots.sort_by(|a, b| a.key.cmp(&b.key));
    Ok(snapshots)
}

pub async fn stat(config: &Config, ep: &Endpoint, key: &str) -> Result<Option<Snapshot>> {
    let (mut cmd, path) = command(config, ep, "rustclone_stat")?;
    cmd.args(["lsjson", &join(&path, key), "--stat"]);
    if !config.transfer.active() {
        cmd.arg("--hash");
    }
    let output = cmd.output().await?;
    if matches!(output.status.code(), Some(3 | 4)) {
        return Ok(None);
    }
    let item: Item = serde_json::from_slice(&checked(output)?)?;
    if item.is_dir {
        return Ok(None);
    }
    Ok(Some(item.snapshot()?))
}

fn unchanged(expected: &Snapshot, actual: Option<Snapshot>) -> Result<()> {
    let actual = actual.context("bridge source disappeared")?;
    ensure!(
        expected.size == actual.size
            && expected.modified == actual.modified
            && expected.etag == actual.etag,
        "bridge object changed since planning: {}",
        expected.key
    );
    Ok(())
}

pub async fn execute(config: &Config, task: &Task) -> Result<()> {
    crate::engine::execute(config, task).await
}
/// Preserve upstream hash selection for explicitly configured bridge backends.
pub(crate) async fn check(config: &Config, task: &Task) -> Result<bool> {
    ensure!(
        !task.object.key.contains(['\n', '\r']),
        "bridge cannot represent newline-containing keys"
    );
    let (mut cmd, source) = command(config, &task.source, "rustclone_src")?;
    let destination = resolve(config, &task.destination, "rustclone_dst", &mut cmd)?;
    let parent = task.target_key().rsplit_once('/').map_or("", |(p, _)| p);
    let destination = if parent.is_empty() {
        destination
    } else {
        join(&destination, parent)
    };
    let output = cmd
        .args([
            "check",
            &join(&source, &task.object.key),
            &destination,
            "--one-way",
            "--combined",
            "-",
        ])
        .output()
        .await?;
    if !output.status.success()
        && output
            .stdout
            .split(|b| *b == b'\n')
            .any(|line| line.starts_with(b"* "))
    {
        return Ok(false);
    }
    checked(output)?;
    Ok(true)
}
pub(crate) async fn execute_verified(config: &Config, task: &Task) -> Result<Option<CopyReceipt>> {
    ensure!(
        matches!(task.action, Action::Copy | Action::Check | Action::Delete),
        "bridge move requires a verified copy receipt"
    );
    storage::validate_key(&task.object.key, false)?;
    ensure!(
        !task.object.key.contains(['\n', '\r']),
        "bridge cannot represent newline-containing keys"
    );
    storage::validate_local_key(&task.source, &task.object.key)?;
    storage::validate_key(task.target_key(), false)?;
    storage::validate_local_key(&task.destination, task.target_key())?;
    let key = &task.object.key;
    if task.action == Action::Delete {
        let actual = stat(config, &task.destination, key).await?;
        if actual.is_none() {
            return Ok(None);
        }
        unchanged(&task.object, actual)?;
        let (mut cmd, path) = command(config, &task.destination, "rustclone_dst")?;
        crate::cluster::before_publish().await?;
        checked(cmd.args(["deletefile", &join(&path, key)]).output().await?)?;
        return Ok(None);
    }
    unchanged(&task.object, stat(config, &task.source, key).await?)?;
    if task.action == Action::Copy {
        let (mut cmd, source) = command(config, &task.source, "rustclone_src")?;
        let destination = resolve(config, &task.destination, "rustclone_dst", &mut cmd)?;
        cmd.args([
            "copyto",
            &join(&source, key),
            &join(&destination, task.target_key()),
        ]);
        cmd.arg(if task.transfer.force_data() {
            "--ignore-times"
        } else if task.transfer.checksum {
            "--checksum"
        } else if task.transfer.update {
            "--update"
        } else if task.transfer.modify_window.is_some() {
            "--modify-window"
        } else {
            "--checksum"
        });
        if let Some(ns) = task.transfer.modify_window {
            if !task.transfer.force_data() && !task.transfer.checksum && !task.transfer.update {
                cmd.arg(format!("{ns}ns"));
            } else {
                cmd.arg("--modify-window").arg(format!("{ns}ns"));
            }
        }
        if task.transfer.ignore_existing {
            cmd.arg("--ignore-existing");
        }
        crate::cluster::before_publish().await?;
        checked(cmd.output().await?)?;
        unchanged(&task.object, stat(config, &task.source, key).await?)?;
    }
    let (source_hash, destination_hash) = tokio::try_join!(
        digest(config, &task.source, key),
        digest(config, &task.destination, task.target_key())
    )?;
    ensure!(
        source_hash == destination_hash,
        "bridge checksum mismatch: {key}"
    );
    unchanged(&task.object, stat(config, &task.source, key).await?)?;
    Ok((task.action == Action::Copy).then_some(CopyReceipt {
        size: source_hash.0,
        sha256: source_hash.1,
    }))
}

pub(crate) async fn digest(
    config: &Config,
    endpoint: &Endpoint,
    key: &str,
) -> Result<(u64, String)> {
    let (mut cmd, path) = command(config, endpoint, "rustclone_hash")?;
    let mut child = cmd
        .args(["cat", &join(&path, key)])
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()?;
    let mut stdout = child.stdout.take().context("missing rclone output")?;
    // Keep the read buffer out of the async future's stack frame. Native execution shares
    // the same future type; embedding arrays here made nested copy/reclaim tests overflow.
    let mut buffer = vec![0u8; 64 * 1024];
    let mut hash = Sha256::new();
    let mut size = 0;
    loop {
        let n = stdout.read(&mut buffer).await?;
        if n == 0 {
            break;
        }
        hash.update(&buffer[..n]);
        size += n as u64;
    }
    ensure!(
        child.wait().await?.success(),
        "rclone cat failed during bridge verification"
    );
    Ok((size, hex::encode(hash.finalize())))
}
pub(crate) async fn spool(
    config: &Config,
    endpoint: &Endpoint,
    key: &str,
    file: &std::fs::File,
) -> Result<()> {
    let (mut cmd, path) = command(config, endpoint, "rustclone_sum")?;
    checked(
        cmd.args(["cat", &join(&path, key)])
            .stdout(Stdio::from(file.try_clone()?))
            .stderr(Stdio::piped())
            .spawn()?
            .wait_with_output()
            .await?,
    )?;
    Ok(())
}
pub(crate) async fn set_time(
    config: &Config,
    endpoint: &Endpoint,
    object: &Snapshot,
    time: &str,
) -> Result<bool> {
    let (mut cmd, path) = command(config, endpoint, "rustclone_time")?;
    checked(
        cmd.args([
            "touch",
            "--no-create",
            "--timestamp",
            time,
            &join(&path, &object.key),
        ])
        .output()
        .await?,
    )?;
    Ok(true)
}
pub(crate) async fn hash(
    config: &Config,
    endpoint: &Endpoint,
    object: &Snapshot,
    hash: crate::listing::Hash,
    download: bool,
) -> Result<String> {
    let (mut cmd, path) = command(config, endpoint, "rustclone_hash")?;
    cmd.args(["hashsum", hash.name(), &join(&path, &object.key)]);
    if download {
        cmd.arg("--download");
    }
    let bytes = checked(cmd.output().await?)?;
    let output = String::from_utf8(bytes)?;
    Ok(output
        .split_once("  ")
        .context("invalid bridge checksum output")?
        .0
        .to_lowercase())
}

pub(crate) async fn remove_file(config: &Config, endpoint: &Endpoint, key: &str) -> Result<()> {
    ensure!(
        !key.contains(['\n', '\r']),
        "bridge cannot represent newline-containing keys"
    );
    let (mut cmd, path) = command(config, endpoint, "rustclone_remove_source")?;
    checked(cmd.args(["deletefile", &join(&path, key)]).output().await?)?;
    Ok(())
}

/// Parse one lsjson array element at a time through a bounded channel. Dropping
/// the consumer kills the child and closes its stdout rather than orphaning it.
pub(crate) fn stream_list(
    config: &Config,
    ep: &Endpoint,
    allow_missing: bool,
) -> Result<futures::stream::BoxStream<'static, Result<Snapshot>>> {
    use futures::StreamExt;
    let (mut cmd, path) = command(config, ep, "rustclone_list")?;
    cmd.args(["lsjson", &path, "--recursive", "--files-only"]);
    if !config.transfer.active() {
        cmd.arg("--hash");
    }
    let mut child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("install rclone or set RUSTCLONE_RCLONE_BIN")?;
    let stdout = child.stdout.take().context("bridge stdout missing")?;
    let mut stderr = child.stderr.take().context("bridge stderr missing")?;
    let (tx, rx) = tokio::sync::mpsc::channel(128);
    struct Items(tokio::sync::mpsc::Sender<Snapshot>);
    impl<'de> serde::de::Visitor<'de> for Items {
        type Value = ();
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a Rclone lsjson array")
        }
        fn visit_seq<A: serde::de::SeqAccess<'de>>(
            self,
            mut sequence: A,
        ) -> std::result::Result<(), A::Error> {
            while let Some(item) = sequence.next_element::<Item>()? {
                let item = item.snapshot().map_err(serde::de::Error::custom)?;
                self.0
                    .blocking_send(item)
                    .map_err(|_| serde::de::Error::custom("manifest receiver closed"))?;
            }
            Ok(())
        }
    }
    let parser = tokio::task::spawn_blocking(move || -> Result<()> {
        use serde::de::Deserializer;
        let reader = tokio_util::io::SyncIoBridge::new(stdout);
        let mut deserializer = serde_json::Deserializer::from_reader(reader);
        deserializer.deserialize_seq(Items(tx))?;
        deserializer.end()?;
        Ok(())
    });
    let errors = tokio::spawn(async move {
        let mut out = Vec::new();
        let mut buffer = [0u8; 8192];
        loop {
            let n = stderr.read(&mut buffer).await?;
            if n == 0 {
                break;
            }
            let remaining = 65536usize.saturating_sub(out.len());
            out.extend_from_slice(&buffer[..n.min(remaining)]);
        }
        Ok::<_, anyhow::Error>(out)
    });
    struct State {
        child: tokio::process::Child,
        rx: tokio::sync::mpsc::Receiver<Snapshot>,
        parser: tokio::task::JoinHandle<Result<()>>,
        errors: tokio::task::JoinHandle<Result<Vec<u8>>>,
        seen: bool,
        allow_missing: bool,
    }
    Ok(futures::stream::try_unfold(
        State {
            child,
            rx,
            parser,
            errors,
            seen: false,
            allow_missing,
        },
        |mut state| async move {
            if let Some(item) = state.rx.recv().await {
                state.seen = true;
                return Ok(Some((item, state)));
            }
            let parsed = state.parser.await?;
            let status =
                tokio::time::timeout(std::time::Duration::from_secs(30), state.child.wait())
                    .await
                    .context("bridge did not exit after listing")??;
            let stderr = state.errors.await??;
            if state.allow_missing && !state.seen && status.code() == Some(3) {
                return Ok(None);
            }
            checked(Output {
                status,
                stdout: vec![],
                stderr,
            })?;
            parsed?;
            Ok(None)
        },
    )
    .boxed())
}

/// Query the configured upstream backend once during planning, never once per object.
pub(crate) async fn comparison_capabilities(
    config: &Config,
    endpoint: &Endpoint,
) -> Result<(u64, Vec<String>)> {
    let (mut cmd, path) = command(config, endpoint, "rustclone_compare")?;
    let output = checked(cmd.args(["backend", "features", &path]).output().await?)?;
    let value: serde_json::Value = serde_json::from_slice(&output)?;
    let precision = value
        .get("Precision")
        .and_then(|v| v.as_i64())
        .context("missing upstream backend precision")?;
    // Rclone's ModTimeNotSupported sentinel (100 years) uses a one-second update fallback.
    let precision = if precision >= 3_153_600_000_000_000_000 {
        3_153_600_000_000_000_000
    } else {
        ensure!(precision > 0, "invalid upstream backend precision");
        precision as u64
    };
    let hashes = value
        .get("Hashes")
        .and_then(|v| v.as_array())
        .context("missing upstream backend hashes")?
        .iter()
        .map(|v| {
            v.as_str()
                .context("invalid upstream backend hash")
                .map(str::to_lowercase)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((precision, hashes))
}
