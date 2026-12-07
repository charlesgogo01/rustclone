use futures::{StreamExt, TryStreamExt};
use object_store::{GetOptions, GetRange, ObjectStoreExt, PutMode, PutOptions, path::Path};
use rustclone::storage::Config;
#[tokio::test]
#[ignore = "requires independent fake-gcs-server fixture"]
async fn gcs_generations_conditionals_ranges_and_publication() -> anyhow::Result<()> {
    let path = std::env::var("GCS_TEST_CONFIG")?;
    let config = Config::load(Some(std::path::Path::new(&path)))?;
    let store = config.store(&config.endpoint("blob:contract", true)?)?;
    let key = Path::parse(" raw [1] %2F & #; ")?;
    store.put(&key, "old content".into()).await?;
    let listed = store.list(None).try_collect::<Vec<_>>().await?;
    let head = store.head(&key).await?;
    let read = store.get(&key).await?;
    assert_eq!(
        (listed[0].size, listed[0].last_modified, &listed[0].e_tag),
        (head.size, head.last_modified, &head.e_tag),
        "list and HEAD must expose the same source snapshot"
    );
    assert_eq!(
        (head.size, head.last_modified, &head.e_tag),
        (read.meta.size, read.meta.last_modified, &read.meta.e_tag),
        "HEAD and GET must expose the same source snapshot"
    );
    assert_eq!(listed[0].version, head.version);
    assert_eq!(head.version, read.meta.version);
    let mut upload = store.put_multipart(&key).await?;
    let first = upload.put_part("first".into());
    let second = upload.put_part("second".into());
    second.await?;
    first.await?;
    assert_eq!(
        store.get(&key).await?.bytes().await?.as_ref(),
        b"old content"
    );
    upload.complete().await?;
    assert_eq!(
        store.get(&key).await?.bytes().await?.as_ref(),
        b"firstsecond"
    );
    let mut aborted = store.put_multipart(&key).await?;
    aborted.put_part("never publish".into()).await?;
    aborted.abort().await?;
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
        Err(object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. })
    ));
    let actual = store.head(&key).await?;
    store
        .put_opts(
            &key,
            "conditional".into(),
            PutOptions {
                mode: PutMode::Update(object_store::UpdateVersion {
                    e_tag: actual.e_tag.clone(),
                    version: actual.version.clone(),
                }),
                ..Default::default()
            },
        )
        .await?;
    assert!(
        store
            .put_opts(
                &key,
                "must not publish".into(),
                PutOptions {
                    mode: PutMode::Update(object_store::UpdateVersion {
                        e_tag: None,
                        version: actual.version
                    }),
                    ..Default::default()
                }
            )
            .await
            .is_err()
    );
    store.put(&key, "firstsecond".into()).await?;
    let actual = store.head(&key).await?;
    assert!(matches!(
        store
            .get_opts(
                &key,
                GetOptions {
                    if_match: Some("wrong-etag".into()),
                    ..Default::default()
                }
            )
            .await,
        Err(object_store::Error::Precondition { .. })
    ));
    assert_eq!(
        store
            .get_opts(
                &key,
                GetOptions {
                    range: Some(GetRange::Bounded(3..7)),
                    if_match: actual.e_tag,
                    ..Default::default()
                }
            )
            .await?
            .bytes()
            .await?
            .as_ref(),
        b"stse"
    );
    assert_eq!(store.list(None).try_collect::<Vec<_>>().await?.len(), 1);
    store.put(&key, "".into()).await?;
    assert_eq!(store.head(&key).await?.size, 0);
    store.delete(&key).await?;
    store.delete(&key).await?;
    let input_error = object_store::Error::NotFound {
        path: "upstream-input".into(),
        source: std::io::Error::other("fixture scan error").into(),
    };
    assert!(
        store
            .delete_stream(futures::stream::iter([Err(input_error)]).boxed())
            .try_next()
            .await
            .is_err()
    );
    {
        let versioned = Path::parse("versioned")?;
        let initial = store.put(&versioned, "old version".into()).await?;
        let version = initial
            .version
            .expect("fixture must expose GCS generations");
        store.put(&versioned, "new version".into()).await?;
        assert_eq!(
            store
                .get_opts(
                    &versioned,
                    GetOptions {
                        version: Some(version),
                        ..Default::default()
                    }
                )
                .await?
                .bytes()
                .await?
                .as_ref(),
            b"old version"
        );
        assert_eq!(
            store.get(&versioned).await?.bytes().await?.as_ref(),
            b"new version"
        );
        store.delete(&versioned).await?;
    }
    Ok(())
}
