use object_store::{GetOptions, ObjectStoreExt, PutMode, PutOptions, path::Path};
use rustclone::{native::ServiceConfig, storage::Config};

#[tokio::test]
#[ignore = "requires independent WebDAV fixture server"]
async fn native_webdav_multipart_order_abort_and_preconditions() -> anyhow::Result<()> {
    let endpoint = std::env::var("WEBDAV_TEST_URL")?;
    let mut cfg = Config::default();
    cfg.services.insert(
        "dav".into(),
        ServiceConfig::Webdav {
            endpoint,
            username_env: Some("DAV_USER".into()),
            password_env: Some("DAV_PASS".into()),
            bearer_token_env: None,
            allow_http: true,
        },
    );
    let ep = cfg.endpoint("dav:contract", true)?;
    let store = cfg.store(&ep)?;
    let key = Path::parse(" parts [1] %2F.bin ")?;
    let mut upload = store.put_multipart(&key).await?;
    let first = upload.put_part(b"first".as_slice().into());
    let second = upload.put_part(b"second".as_slice().into());
    second.await?;
    first.await?;
    upload.complete().await?;
    assert_eq!(
        store.get(&key).await?.bytes().await?.as_ref(),
        b"firstsecond"
    );
    let mut aborted = store.put_multipart(&key).await?;
    aborted
        .put_part(b"do not publish".as_slice().into())
        .await?;
    aborted.abort().await?;
    assert_eq!(
        store.get(&key).await?.bytes().await?.as_ref(),
        b"firstsecond"
    );
    let error = store
        .put_opts(
            &key,
            b"do not overwrite".as_slice().into(),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(error, object_store::Error::AlreadyExists { .. }));
    assert_eq!(
        store.get(&key).await?.bytes().await?.as_ref(),
        b"firstsecond"
    );
    let error = store
        .get_opts(
            &key,
            GetOptions {
                if_match: Some("wrong-etag".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(error, object_store::Error::Precondition { .. }));
    let listing = rustclone::storage::list(&store).await?;
    assert_eq!(listing.len(), 1);
    assert_eq!(listing[0].key, key.as_ref());
    Ok(())
}
