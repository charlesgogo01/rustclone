//! Logical Rclone modification times remain separate from storage identity snapshots.
use crate::{model::*, storage::Config};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use object_store::{Attribute, Attributes, GetOptions, path::Path};
pub(crate) const UNSUPPORTED: u64 = 3_153_600_000_000_000_000;
#[derive(Clone, Debug)]
pub(crate) struct MetadataUpdate {
    pub attributes: Attributes,
    pub etag: Option<String>,
    pub version: Option<String>,
    pub metageneration: Option<u64>,
}
#[derive(Clone, Debug)]
pub(crate) struct GcsMetageneration(pub u64);
pub(crate) fn canonical(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(chrono::SecondsFormat::Nanos, true)
}
pub(crate) async fn selected(
    config: &Config,
    endpoint: &Endpoint,
    object: &Snapshot,
) -> Result<bool> {
    if !config.filter.file(&object.key, object.size) {
        return Ok(false);
    }
    if config.transfer.native_default
        && (config.filter.spec().mod_time_from.is_some()
            || config.filter.spec().mod_time_to.is_some())
    {
        let mut logical = object.clone();
        logical.modified = read(config, endpoint, object).await?;
        config.filter.object(&logical)
    } else {
        config.filter.object(object)
    }
}
pub(crate) fn parse(t: &str) -> Result<DateTime<Utc>> {
    Ok(DateTime::parse_from_rfc3339(t)?.with_timezone(&Utc))
}
pub(crate) fn float_time(value: &str) -> Option<DateTime<Utc>> {
    if value.is_empty() {
        return None;
    }
    let value = if let Some((head, tail)) = value.split_once('.') {
        format!("{head}{:0<9}", tail.get(..tail.len().min(9))?)
    } else {
        format!("{value}000000000")
    };
    let ns = value.parse::<i64>().ok()?;
    Some(DateTime::from_timestamp_nanos(ns))
}
pub(crate) fn float_string(time: &str) -> Result<String> {
    let ns = parse(time)?
        .timestamp_nanos_opt()
        .context("modification time exceeds nanosecond range")?;
    let magnitude = ns.unsigned_abs();
    let seconds = magnitude / 1_000_000_000;
    let fraction = format!("{:09}", magnitude % 1_000_000_000);
    let fraction = fraction.trim_end_matches('0');
    Ok(format!(
        "{}{seconds}{}",
        if ns < 0 { "-" } else { "" },
        if fraction.is_empty() {
            String::new()
        } else {
            format!(".{fraction}")
        }
    ))
}
fn crypto_base(
    config: &Config,
    endpoint: &Endpoint,
    key: &str,
) -> Result<Option<(Endpoint, String)>> {
    let Some(name) = &endpoint.remote else {
        return Ok(None);
    };
    let Some((spec, mut base)) = crate::crypt::definition(config, name)? else {
        return Ok(None);
    };
    let plain = if endpoint.root.is_empty() {
        key.to_owned()
    } else {
        format!("{}/{key}", endpoint.root)
    };
    let encoded = spec.cipher(config)?.path(&plain, false, false, spec)?;
    if let Some((parent, key)) = encoded.rsplit_once('/') {
        base.root = if base.root.is_empty() {
            parent.into()
        } else {
            format!("{}/{parent}", base.root)
        };
        Ok(Some((base, key.into())))
    } else {
        Ok(Some((base, encoded)))
    }
}
pub(crate) async fn precision(config: &Config, endpoint: &Endpoint, fallback: u64) -> Result<u64> {
    if let Some(name) = &endpoint.remote {
        if let Some((_, base)) = crate::crypt::definition(config, name)? {
            return Box::pin(precision(config, &base, fallback)).await;
        }
        if let Some(service @ crate::native::ServiceConfig::Ftp { .. }) = config.service(name) {
            let ftp =
                crate::ftp::FtpStore::new(&service, &endpoint.root, &|name| config.env(name))?;
            return Ok(if ftp.can_set_time().await? {
                1_000_000_000
            } else {
                UNSUPPORTED
            });
        }
    }
    Ok(fallback)
}
pub(crate) async fn read(
    config: &Config,
    endpoint: &Endpoint,
    object: &Snapshot,
) -> Result<String> {
    if let Some((base, key)) = crypto_base(config, endpoint, &object.key)? {
        let actual = crate::source::stat(config, &base, &key, config.is_bridge(&base))
            .await?
            .context("encrypted backing object disappeared")?;
        return Box::pin(read(config, &base, &actual)).await;
    }
    if config.is_bridge(endpoint) {
        return Ok(canonical(parse(&object.modified)?));
    }
    let Some(name) = &endpoint.remote else {
        return Ok(canonical(parse(&object.modified)?));
    };
    let service = config.service(name);
    let cloud = matches!(
        service,
        Some(
            crate::native::ServiceConfig::TosNative { .. }
                | crate::native::ServiceConfig::AzureBlob(_)
                | crate::native::ServiceConfig::Gcs(_)
        )
    ) || service.is_none();
    if !cloud {
        return Ok(canonical(parse(&object.modified)?));
    }
    let result = config
        .store(endpoint)?
        .get_opts(
            &Path::parse(&object.key)?,
            GetOptions {
                head: true,
                if_match: object.etag.clone(),
                version: object.version.clone(),
                ..Default::default()
            },
        )
        .await?;
    crate::engine::unchanged(object, &result.meta)?;
    let get = |name: &str| {
        result
            .attributes
            .get(&Attribute::Metadata(name.to_owned().into()))
            .map(|s| s.as_ref())
    };
    let rfc = matches!(
        service,
        Some(crate::native::ServiceConfig::AzureBlob(_) | crate::native::ServiceConfig::Gcs(_))
    );
    if let Some(value) = get("mtime") {
        if rfc {
            if let Ok(time) = parse(value) {
                return Ok(canonical(time));
            }
        } else if let Some(time) = float_time(value) {
            return Ok(canonical(time));
        }
    }
    if matches!(service, Some(crate::native::ServiceConfig::Gcs(_)))
        && let Some(value) = get("goog-reserved-file-mtime")
        && let Ok(seconds) = value.parse::<i64>()
        && let Some(time) = DateTime::from_timestamp(seconds, 0)
    {
        return Ok(canonical(time));
    }
    Ok(canonical(parse(&object.modified)?))
}
pub(crate) fn attributes(config: &Config, endpoint: &Endpoint, time: &str) -> Result<Attributes> {
    if let Some((base, _)) = crypto_base(config, endpoint, "placeholder")? {
        return attributes(config, &base, time);
    }
    let mut out = Attributes::new();
    if let Some(name) = &endpoint.remote {
        match config.service(name) {
            Some(
                crate::native::ServiceConfig::AzureBlob(_) | crate::native::ServiceConfig::Gcs(_),
            ) => {
                out.insert(
                    Attribute::Metadata("mtime".into()),
                    canonical(parse(time)?).into(),
                );
                if matches!(
                    config.service(name),
                    Some(crate::native::ServiceConfig::Gcs(_))
                ) {
                    out.insert(
                        Attribute::Metadata("goog-reserved-file-mtime".into()),
                        parse(time)?.timestamp().to_string().into(),
                    );
                }
            }
            Some(crate::native::ServiceConfig::TosNative { .. }) | None
                if !config.is_bridge(endpoint) =>
            {
                out.insert(
                    Attribute::Metadata("mtime".into()),
                    float_string(time)?.into(),
                );
            }
            _ => (),
        }
    }
    Ok(out)
}
pub(crate) async fn upload_attributes(
    config: &Config,
    task: &Task,
    time: &str,
) -> Result<Attributes> {
    use base64::Engine;
    let mut out = attributes(config, &task.destination, time)?;
    let s3 = if let Some(name) = &task.destination.remote {
        !config.is_bridge(&task.destination)
            && crate::crypt::definition(config, name)?.is_none()
            && matches!(
                config.service(name),
                None | Some(crate::native::ServiceConfig::TosNative { .. })
            )
    } else {
        false
    };
    if s3
        && task.object.size > crate::upload::part_size(task.object.size)?
        && crate::stored_hash::eligible(config, &task.source, true)
        && let Ok(Some(md5)) =
            crate::stored_hash::read(config, &task.source, &task.object, true).await
    {
        out.insert(
            Attribute::Metadata("md5chksum".into()),
            base64::engine::general_purpose::STANDARD
                .encode(hex::decode(md5)?)
                .into(),
        );
    }
    Ok(out)
}
/// False means that this backend cannot repair time without copying data.
pub(crate) async fn set(
    config: &Config,
    endpoint: &Endpoint,
    object: &Snapshot,
    time: &str,
) -> Result<bool> {
    if let Some((base, key)) = crypto_base(config, endpoint, &object.key)? {
        let actual = crate::source::stat(config, &base, &key, config.is_bridge(&base))
            .await?
            .context("encrypted backing object disappeared")?;
        return Box::pin(set(config, &base, &actual, time)).await;
    }
    crate::cluster::before_publish().await?;
    if config.is_bridge(endpoint) {
        return crate::bridge::set_time(config, endpoint, object, time).await;
    }
    if endpoint.remote.is_none() {
        crate::storage::validate_local_key(endpoint, &object.key)?;
        let path = std::path::Path::new(&endpoint.root).join(&object.key);
        let file = std::fs::File::open(path)?;
        file.set_times(
            std::fs::FileTimes::new().set_modified(std::time::SystemTime::from(parse(time)?)),
        )?;
        return Ok(true);
    }
    let name = endpoint.remote.as_ref().unwrap();
    match config.service(name) {
        Some(service @ crate::native::ServiceConfig::TosNative { .. }) => {
            crate::tos_upload::TosMultipart::new(config, &service)?
                .set_time(endpoint, object, time)
                .await?
        }
        Some(crate::native::ServiceConfig::AzureBlob(service)) => {
            service.set_time(config, endpoint, object, time).await?
        }
        Some(crate::native::ServiceConfig::Gcs(_)) => {
            let store = config.store(endpoint)?;
            let path = Path::parse(&object.key)?;
            let result = store
                .get_opts(
                    &path,
                    GetOptions {
                        head: true,
                        if_match: object.etag.clone(),
                        version: object.version.clone(),
                        ..Default::default()
                    },
                )
                .await?;
            crate::engine::unchanged(object, &result.meta)?;
            let mut attributes = result.attributes;
            attributes.insert(
                Attribute::Metadata("mtime".into()),
                canonical(parse(time)?).into(),
            );
            attributes.insert(
                Attribute::Metadata("goog-reserved-file-mtime".into()),
                parse(time)?.timestamp().to_string().into(),
            );
            let update = MetadataUpdate {
                attributes,
                etag: object.etag.clone(),
                version: result.meta.version,
                metageneration: result.extensions.get::<GcsMetageneration>().map(|g| g.0),
            };
            let mut options = object_store::CopyOptions::new();
            options.extensions.insert(update);
            store.copy_opts(&path, &path, options).await?;
        }
        Some(service @ crate::native::ServiceConfig::Sftp { .. }) => {
            crate::sftp::SftpStore::new(&service, &endpoint.root, &|name| config.env(name))?
                .set_time(&object.key, parse(time)?)
                .await?
        }
        Some(service @ crate::native::ServiceConfig::Ftp { .. }) => {
            return crate::ftp::FtpStore::new(&service, &endpoint.root, &|name| config.env(name))?
                .set_time(&object.key, parse(time)?)
                .await;
        }
        Some(_) => return Ok(false),
        None => {
            if object.size > 5 * 1024 * 1024 * 1024 {
                return Ok(false);
            }
            crate::s3_time::set(config, &config.remote(name)?, endpoint, object, time).await?;
        }
    }
    Ok(true)
}
pub(crate) async fn copied(config: &Config, task: &Task, time: &str) -> Result<()> {
    let target = crate::source::stat(
        config,
        &task.destination,
        task.target_key(),
        config.is_bridge(&task.destination),
    )
    .await?
    .context("copied destination disappeared")?;
    // Object-store uploads already carried mtime; directory backends need a setter.
    if attributes(config, &task.destination, time)?.is_empty() {
        let _ = set(config, &task.destination, &target, time).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn frozen_crypt_namespaces_never_receive_plaintext_md5_upload_metadata() -> Result<()> {
        let root = tempfile::tempdir()?;
        let src = root.path().join("source");
        std::fs::create_dir(&src)?;
        std::fs::write(src.join("large"), vec![0u8; 17 * 1024 * 1024])?;
        let mut config = crate::config_ini::load(
            &format!(
                "[vault]\ntype=crypt\nremote={}\npassword={}\n",
                root.path().join("encrypted").display(),
                crate::config_ini::obscure("time-fixture")
            ),
            &Default::default(),
        )?;
        config.transfer.native_default = true;
        let plan =
            crate::engine::plan(&config, src.to_str().unwrap(), "vault:data", Mode::Copy).await?;
        let task = &plan.tasks[0];
        assert!(
            task.destination
                .remote
                .as_deref()
                .unwrap()
                .starts_with("@crypt/")
        );
        assert!(
            upload_attributes(&config, task, &task.object.modified)
                .await?
                .is_empty()
        );
        Ok(())
    }
    #[test]
    fn swift_decimal_times_use_integer_nanoseconds_and_reject_exponents() {
        for (input, expected) in [
            ("1700000000.123456789", "2023-11-14T22:13:20.123456789Z"),
            ("1700000000.12345678999", "2023-11-14T22:13:20.123456789Z"),
            ("0.1", "1970-01-01T00:00:00.100000000Z"),
            ("-0.1", "1969-12-31T23:59:59.900000000Z"),
            ("1700000000", "2023-11-14T22:13:20.000000000Z"),
        ] {
            assert_eq!(canonical(float_time(input).unwrap()), expected);
            assert_eq!(
                float_time(&float_string(expected).unwrap()),
                float_time(input)
            );
        }
        for invalid in ["1e9", "NaN", "", "1.2.3", "9223372037", "x"] {
            assert!(float_time(invalid).is_none(), "{invalid}");
        }
        assert_eq!(
            float_string("2023-11-14T22:13:20.120000000Z").unwrap(),
            "1700000000.12"
        );
    }
}
