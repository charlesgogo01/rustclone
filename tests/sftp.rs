use futures::TryStreamExt;
use object_store::{ObjectStoreExt, PutMode, PutOptions, path::Path};
use rustclone::storage::Config;

#[tokio::test]
#[ignore = "requires independent SSH/SFTP fixture server"]
async fn sftp_spooling_abort_raw_names_and_explicit_unsupported_conditions() -> anyhow::Result<()> {
    let endpoint = std::env::var("SFTP_TEST_URL")?;
    let known = std::env::var("SFTP_TEST_KNOWN_HOSTS")?;
    let config: Config = toml::from_str(&format!(
        "[services.ssh]\nkind='sftp'\nendpoint='{endpoint}'\nusername_env='SFTP_USER'\npassword_env='SFTP_PASS'\nknown_hosts_file={known:?}\n"
    ))?;
    let store = config.store(&config.endpoint("ssh:contract", true)?)?;
    let key = Path::parse(" raw [1] %2F ; ")?;
    store.put(&key, "old contents".into()).await?;
    let mut upload = store.put_multipart(&key).await?;
    let first = upload.put_part("first".into());
    let second = upload.put_part("second".into());
    second.await?;
    first.await?;
    assert_eq!(
        store.get(&key).await?.bytes().await?.as_ref(),
        b"old contents"
    );
    upload.complete().await?;
    assert_eq!(
        store.get(&key).await?.bytes().await?.as_ref(),
        b"firstsecond"
    );
    let mut aborted = store.put_multipart(&key).await?;
    aborted.put_part("should never publish".into()).await?;
    aborted.abort().await?;
    assert!(aborted.complete().await.is_err());
    assert_eq!(
        store.get(&key).await?.bytes().await?.as_ref(),
        b"firstsecond"
    );
    assert!(matches!(
        store
            .put_opts(
                &key,
                "x".into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                }
            )
            .await,
        Err(object_store::Error::NotSupported { .. })
    ));
    let values = store.list(None).try_collect::<Vec<_>>().await?;
    assert_eq!(values.len(), 1);
    assert_eq!(values[0].location, key);
    let empty = Path::parse("empty")?;
    store.put(&empty, "".into()).await?;
    assert_eq!(store.head(&empty).await?.size, 0);
    // Both overwrites and zero-byte overwrites must replace, rather than append.
    store.put(&key, "x".into()).await?;
    assert_eq!(store.get(&key).await?.bytes().await?.as_ref(), b"x");
    store.put(&key, "".into()).await?;
    assert_eq!(store.head(&key).await?.size, 0);
    assert!(Path::parse("bad\r\nDELE other").is_err());
    store.delete(&key).await?;
    store.delete(&key).await?;
    store.delete(&empty).await?;
    Ok(())
}
