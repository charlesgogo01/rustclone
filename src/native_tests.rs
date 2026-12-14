//! Protocol contract tests. This is not a real TOS cloud account test.
use crate::{
    native::{NativeStore, ServiceConfig},
    storage::Config,
};
use futures::TryStreamExt;
use http::{Request, Response, StatusCode};
use object_store::{
    GetOptions, GetRange, ObjectStore, ObjectStoreExt, buffered::BufWriter, path::Path,
};
use opendal::{Buffer, HttpBody, HttpTransport, HttpTransporter, OperationContext};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};
use tokio::io::AsyncWriteExt;

#[derive(Clone, Default)]
struct TosFixture {
    state: Arc<Mutex<State>>,
}
#[derive(Default)]
struct State {
    objects: BTreeMap<String, Vec<u8>>,
    uploads: BTreeMap<String, (String, BTreeMap<usize, Vec<u8>>)>,
    operations: Vec<String>,
    checked_signatures: usize,
    continuation_pages: usize,
    part_sizes: Vec<(usize, usize)>,
    version_requests: usize,
    md5_metadata: Option<String>,
    time_metadata: Option<String>,
    metadata_updates: usize,
}

fn percent(value: &str) -> String {
    value
        .as_bytes()
        .iter()
        .map(|&b| {
            if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}
fn hmac(key: &[u8], value: &[u8]) -> Vec<u8> {
    use hmac::{Hmac, Mac};
    let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
    mac.update(value);
    mac.finalize().into_bytes().to_vec()
}
fn verify_signature(request: &Request<Buffer>) {
    let auth = request.headers()["authorization"].to_str().unwrap();
    assert!(
        auth.starts_with("TOS4-HMAC-SHA256 "),
        "must use native TOS, not AWS signing"
    );
    assert_eq!(
        request.uri().authority().unwrap().as_str(),
        "bucket-test.tos-cn-beijing.volces.com"
    );
    assert_eq!(request.headers()["x-tos-security-token"], "fixture-session");
    let fields: BTreeMap<_, _> = auth
        .trim_start_matches("TOS4-HMAC-SHA256 ")
        .split(',')
        .map(|p| p.trim().split_once('=').unwrap())
        .collect();
    let (ak, scope) = fields["Credential"].split_once('/').unwrap();
    assert_eq!(ak, "fixture-ak");
    let date = request.headers()["x-tos-date"].to_str().unwrap();
    assert_eq!(scope, format!("{}/cn-beijing/tos/request", &date[..8]));
    let canonical_path = request
        .uri()
        .path()
        .split('/')
        .map(|s| {
            percent(
                &percent_encoding::percent_decode_str(s)
                    .decode_utf8()
                    .unwrap(),
            )
        })
        .collect::<Vec<_>>()
        .join("/");
    let url = reqwest::Url::parse(&request.uri().to_string()).unwrap();
    let mut pairs: Vec<_> = url
        .query_pairs()
        .map(|(k, v)| (percent(&k), percent(&v)))
        .collect();
    pairs.sort();
    let query = pairs
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    let headers = fields["SignedHeaders"]
        .split(';')
        .map(|name| {
            format!(
                "{name}:{}\n",
                request
                    .headers()
                    .get(name)
                    .map(|v| v.to_str().unwrap())
                    .unwrap_or_else(|| {
                        assert_eq!(name, "host");
                        request.uri().authority().unwrap().as_str()
                    })
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ")
            )
        })
        .collect::<String>();
    let empty_hash = hex::encode(Sha256::digest([]));
    let canonical = format!(
        "{}\n{canonical_path}\n{query}\n{headers}\n{}\n{empty_hash}",
        request.method(),
        fields["SignedHeaders"]
    );
    let to_sign = format!(
        "TOS4-HMAC-SHA256\n{date}\n{scope}\n{}",
        hex::encode(Sha256::digest(canonical.as_bytes()))
    );
    let mut key = hmac(b"fixture-sk", &date.as_bytes()[..8]);
    for value in ["cn-beijing", "tos", "request"] {
        key = hmac(&key, value.as_bytes());
    }
    assert_eq!(
        fields["Signature"],
        hex::encode(hmac(&key, to_sign.as_bytes()))
    );
}

fn response(
    status: StatusCode,
    body: Vec<u8>,
    etag: Option<&str>,
    size: Option<usize>,
) -> Response<HttpBody> {
    let mut result = Response::builder()
        .status(status)
        .header("Content-Length", size.unwrap_or(body.len()).to_string())
        .header("Last-Modified", "Wed, 01 Jan 2025 00:00:00 GMT")
        .header("x-tos-request-id", "fixture-request");
    if let Some(etag) = etag {
        result = result
            .header("ETag", etag)
            .header("x-tos-version-id", "version-1");
    }
    let len = body.len() as u64;
    result
        .body(HttpBody::new(
            futures::stream::iter(vec![Ok(Buffer::from(body))]),
            Some(len),
        ))
        .unwrap()
}
impl HttpTransport for TosFixture {
    async fn fetch(&self, request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        verify_signature(&request);
        let url = reqwest::Url::parse(&request.uri().to_string()).unwrap();
        let query: BTreeMap<String, String> = url
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        let key = percent_encoding::percent_decode_str(url.path().trim_start_matches('/'))
            .decode_utf8()
            .unwrap()
            .to_string();
        let method = request.method().to_string();
        let headers = request.headers().clone();
        let body = request.into_body().to_bytes().to_vec();
        let mut state = self.state.lock().unwrap();
        state.checked_signatures += 1;
        if query.contains_key("versionId") {
            state.version_requests += 1;
        }
        state.operations.push(format!("{method} {key}"));
        let json_response = |value: serde_json::Value| {
            response(
                StatusCode::OK,
                serde_json::to_vec(&value).unwrap(),
                None,
                None,
            )
        };
        if query.contains_key("list-type") {
            let prefix = query.get("prefix").cloned().unwrap_or_default();
            let delimiter = query.get("delimiter").cloned().unwrap_or_default();
            let mut common = BTreeSet::new();
            let mut keys = vec![];
            for key in state.objects.keys().filter(|k| k.starts_with(&prefix)) {
                let suffix = &key[prefix.len()..];
                if delimiter == "/" && suffix.contains('/') {
                    common.insert(format!(
                        "{}{}",
                        prefix,
                        &suffix[..suffix.find('/').unwrap() + 1]
                    ));
                } else {
                    keys.push(key.clone());
                }
            }
            let offset = query
                .get("continuation-token")
                .map(|n| n.parse::<usize>().unwrap())
                .unwrap_or(0);
            if offset > 0 {
                state.continuation_pages += 1;
            }
            let end = (offset + 2).min(keys.len());
            let content:Vec<_>=keys[offset..end].iter().map(|k|serde_json::json!({"Key":k,"Size":state.objects[k].len(),"LastModified":"2025-01-01T00:00:00Z","ETag":format!("\"{}\"",hex::encode(Sha256::digest(&state.objects[k])))})).collect();
            return Ok(json_response(
                serde_json::json!({"Name":"bucket-test","IsTruncated":end<keys.len(),"NextContinuationToken":if end<keys.len(){Some(end.to_string())}else{None},"Contents":content,"CommonPrefixes":common.into_iter().filter(|_|offset==0).map(|p|serde_json::json!({"Prefix":p})).collect::<Vec<_>>()}),
            ));
        }
        if query.contains_key("uploads") {
            if let Some(value) = headers.get("x-tos-meta-mtime") {
                state.time_metadata = Some(value.to_str().unwrap().into());
                assert_eq!(headers["x-tos-meta-md5chksum"], "fixture-md5");
            }
            let id = format!("upload-{}", state.checked_signatures);
            state.uploads.insert(id.clone(), (key, BTreeMap::new()));
            return Ok(json_response(serde_json::json!({"UploadId":id})));
        }
        if query.contains_key("metadata") {
            assert_eq!(method, "POST");
            assert!(body.is_empty());
            assert_eq!(headers["x-tos-metadata-directive"], "REPLACE_NEW");
            assert!(!headers.contains_key("content-type"));
            assert_eq!(
                headers["if-match"],
                format!("\"{}\"", hex::encode(Sha256::digest(&state.objects[&key])))
            );
            state.time_metadata = Some(headers["x-tos-meta-mtime"].to_str().unwrap().into());
            state.metadata_updates += 1;
            return Ok(response(StatusCode::OK, vec![], None, None));
        }
        if let Some(id) = query.get("uploadId") {
            if method == "DELETE" {
                state.uploads.remove(id);
                return Ok(response(StatusCode::NO_CONTENT, vec![], None, None));
            }
            if let Some(part) = query.get("partNumber") {
                let part: usize = part.parse().unwrap();
                state.part_sizes.push((part, body.len()));
                state.uploads.get_mut(id).unwrap().1.insert(part, body);
                return Ok(response(
                    StatusCode::OK,
                    vec![],
                    Some(&format!("\"part-{part}\"")),
                    None,
                ));
            }
            let manifest: serde_json::Value = serde_json::from_slice(&body).unwrap();
            let (_, parts) = state.uploads.remove(id).unwrap();
            let mut bytes = vec![];
            for part in manifest["Parts"].as_array().unwrap() {
                let n = part["PartNumber"].as_u64().unwrap() as usize;
                assert_eq!(part["ETag"], format!("part-{n}"));
                bytes.extend_from_slice(&parts[&n]);
            }
            let etag = hex::encode(Sha256::digest(&bytes));
            state.objects.insert(key.clone(), bytes);
            return Ok(json_response(
                serde_json::json!({"Bucket":"bucket-test","Key":key,"ETag":format!("\"{etag}\""),"VersionId":"version-1"}),
            ));
        }
        if method == "PUT" {
            let etag = hex::encode(Sha256::digest(&body));
            state.objects.insert(key, body);
            return Ok(response(
                StatusCode::OK,
                vec![],
                Some(&format!("\"{etag}\"")),
                None,
            ));
        }
        if method == "DELETE" {
            state.objects.remove(&key);
            return Ok(response(StatusCode::NO_CONTENT, vec![], None, None));
        }
        if let Some(bytes) = state.objects.get(&key) {
            let etag = format!("\"{}\"", hex::encode(Sha256::digest(bytes)));
            if let Some(expected) = headers.get("if-match") {
                assert_eq!(expected.to_str().unwrap(), etag);
            }
            if let Some(version) = query.get("versionId") {
                assert_eq!(version, "version-1");
            }
            if method == "HEAD" {
                let mut result = response(StatusCode::OK, vec![], Some(&etag), Some(bytes.len()));
                if let Some(md5) = &state.md5_metadata {
                    result
                        .headers_mut()
                        .insert("x-tos-meta-md5chksum", md5.parse().unwrap());
                }
                return Ok(result);
            }
            if let Some(range) = headers.get("range") {
                let range = range.to_str().unwrap().trim_start_matches("bytes=");
                let (a, b) = range.split_once('-').unwrap();
                let start: usize = a.parse().unwrap();
                let end = if b.is_empty() {
                    bytes.len() - 1
                } else {
                    b.parse::<usize>().unwrap().min(bytes.len() - 1)
                };
                let mut result = response(
                    StatusCode::PARTIAL_CONTENT,
                    bytes[start..=end].to_vec(),
                    Some(&etag),
                    None,
                );
                result.headers_mut().insert(
                    "Content-Range",
                    format!("bytes {start}-{end}/{}", bytes.len())
                        .parse()
                        .unwrap(),
                );
                return Ok(result);
            }
            return Ok(response(StatusCode::OK, bytes.clone(), Some(&etag), None));
        }
        Ok(response(
            StatusCode::NOT_FOUND,
            br#"{"Code":"NoSuchKey","Message":"fixture missing"}"#.to_vec(),
            None,
            None,
        ))
    }
}

fn operator(fixture: TosFixture) -> opendal::Operator {
    let config = ServiceConfig::TosNative {
        endpoint: "https://tos-cn-beijing.volces.com".into(),
        bucket: "bucket-test".into(),
        region: "cn-beijing".into(),
        access_key_env: "AK".into(),
        secret_key_env: "SK".into(),
        session_token_env: Some("TOKEN".into()),
    };
    config
        .operator("data", &|name| {
            Ok(match name {
                "AK" => "fixture-ak",
                "SK" => "fixture-sk",
                _ => "fixture-session",
            }
            .into())
        })
        .unwrap()
        .with_context(OperationContext::new().with_http_transport(HttpTransporter::new(fixture)))
}

#[tokio::test]
async fn native_tos_signatures_raw_keys_ranges_pagination_and_versions() -> anyhow::Result<()> {
    let fixture = TosFixture::default();
    let store = Arc::new(NativeStore::new(operator(fixture.clone()), None));
    let key = Path::parse("folder/space [1] %2F 中文 ")?;
    store.put(&key, b"hello world".as_slice().into()).await?;
    assert_eq!(
        store.get(&key).await?.bytes().await?.as_ref(),
        b"hello world"
    );
    let value = store
        .get_opts(
            &key,
            GetOptions {
                range: Some(GetRange::Bounded(1..5)),
                version: Some("version-1".into()),
                ..Default::default()
            },
        )
        .await?
        .bytes()
        .await?;
    assert_eq!(value.as_ref(), b"ello");
    for n in 0..6 {
        store
            .put(&Path::parse(format!("page-{n}"))?, b"x".as_slice().into())
            .await?;
    }
    let values: Vec<_> = store.list(None).try_collect().await?;
    assert_eq!(values.len(), 7);
    assert!(values.iter().any(|m| m.location == key));
    assert!(
        fixture
            .state
            .lock()
            .unwrap()
            .objects
            .contains_key("data/folder/space [1] %2F 中文 ")
    );
    let list_tag = values
        .iter()
        .find(|m| m.location == key)
        .unwrap()
        .e_tag
        .clone();
    assert_eq!(list_tag, store.head(&key).await?.e_tag);
    let dirs = store.list_with_delimiter(None).await?;
    assert_eq!(dirs.common_prefixes, vec![Path::parse("folder")?]);
    let wrong = store
        .get_opts(
            &key,
            GetOptions {
                if_match: Some("invalid".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(wrong, object_store::Error::Precondition { .. }));
    store.delete(&key).await?;
    assert!(matches!(
        store.head(&key).await,
        Err(object_store::Error::NotFound { .. })
    ));
    let state = fixture.state.lock().unwrap();
    assert!(state.checked_signatures > 20);
    assert!(state.continuation_pages > 0);
    assert!(
        state.version_requests >= 2,
        "version must be forwarded to both metadata and data requests"
    );
    assert!(state.objects.keys().all(|k| k.starts_with("data/")));
    Ok(())
}

#[tokio::test]
async fn native_tos_multipart_publishes_only_on_completion_and_aborts() -> anyhow::Result<()> {
    let fixture = TosFixture::default();
    let store = Arc::new(NativeStore::new(operator(fixture.clone()), None));
    let key = Path::parse(" large.bin ")?;
    let bytes = vec![42u8; 20 * 1024 * 1024 + 11];
    let mut extensions = object_store::Extensions::new();
    extensions.insert(crate::native::UploadTuning {
        chunk_size: 16 * 1024 * 1024,
    });
    let mut writer = BufWriter::with_capacity(store.clone(), key.clone(), 16 * 1024 * 1024)
        .with_max_concurrency(2)
        .with_extensions(extensions);
    for chunk in bytes.chunks(64 * 1024) {
        writer.write_all(chunk).await?;
    }
    assert!(
        !fixture
            .state
            .lock()
            .unwrap()
            .objects
            .contains_key("data/ large.bin ")
    );
    writer.shutdown().await?;
    assert!(
        fixture
            .state
            .lock()
            .unwrap()
            .objects
            .contains_key("data/ large.bin ")
    );
    let mut parts = fixture.state.lock().unwrap().part_sizes.clone();
    parts.sort();
    assert_eq!(
        parts,
        vec![(1, 16 * 1024 * 1024), (2, 4 * 1024 * 1024 + 11)]
    );
    assert_eq!(store.get(&key).await?.bytes().await?.as_ref(), bytes);
    let mut upload = store.put_multipart(&Path::parse("aborted")?).await?;
    upload.put_part(vec![0u8; 9 * 1024 * 1024].into()).await?;
    upload.put_part(vec![1u8; 9 * 1024 * 1024].into()).await?;
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        while fixture.state.lock().unwrap().uploads.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    assert!(!fixture.state.lock().unwrap().uploads.is_empty());
    upload.abort().await?;
    let state = fixture.state.lock().unwrap();
    assert!(state.uploads.is_empty());
    assert!(!state.objects.contains_key("data/aborted"));
    Ok(())
}

#[test]
fn physical_aliases_and_old_configuration_fingerprints() -> anyhow::Result<()> {
    let cfg: Config = toml::from_str(
        r#"
      [remotes.s3tos]
      kind="tos"
      bucket="bucket-test"
      region="us-east-1"
      endpoint="https://tos-s3-cn-beijing.ivolces.com"
      [services.native]
      kind="tos-native"
      endpoint="https://tos-cn-beijing.volces.com"
      bucket="bucket-test"
      region="cn-beijing"
      access_key_env="AK"
      secret_key_env="SK"
      [services.dav]
      kind="webdav"
      endpoint="https://example.com/dav"
      [services.child]
      kind="webdav"
      endpoint="https://example.com/dav/sub"
      [services.ftp]
      kind="ftp"
      endpoint="ftps://example.com/base%20%252F"
      username_env="FTP_USER"
      password_env="FTP_PASS"
      [services.ftpalias]
      kind="ftp"
      endpoint="ftp://example.com:21/base%20%252F/sub"
      username_env="OTHER_USER"
      password_env="OTHER_PASS"
      allow_plaintext=true
    "#,
    )?;
    assert!(cfg.endpoints_overlap(
        &cfg.endpoint("native:prefix", false)?,
        &cfg.endpoint("s3tos:prefix/a", false)?
    )?);
    assert!(cfg.endpoints_overlap(
        &cfg.endpoint("dav:sub", false)?,
        &cfg.endpoint("child:", false)?
    )?);
    assert!(cfg.endpoints_overlap(
        &cfg.endpoint("ftp:sub", false)?,
        &cfg.endpoint("ftpalias:", false)?
    )?);
    let plaintext: crate::native::ServiceConfig = toml::from_str(
        "kind='ftp'\nendpoint='ftp://example.com'\nusername_env='U'\npassword_env='P'",
    )?;
    assert!(plaintext.validate().is_err());
    let old = b"{\"remotes\":{},\"bridges\":{},\"rclone_config\":null}";
    assert_eq!(
        Config::default().fingerprint()?,
        hex::encode(Sha256::digest(old))
    );
    assert!(!Config::default().uses_obs("coordinator-defined:bucket/prefix")?);
    assert!(!cfg.uses_obs("dav:prefix")?);
    assert!(!cfg.uses_obs("s3tos:prefix")?);
    let mut obs = cfg.clone();
    let mut remote = obs.remotes["s3tos"].clone();
    remote.kind = "obs".into();
    remote.endpoint = None;
    obs.remotes.insert("obs".into(), remote);
    obs.aliases.insert("obs-alias".into(), "obs:prefix".into());
    assert!(obs.uses_obs("obs:prefix")?);
    assert!(obs.uses_obs("obs-alias:nested")?);
    Ok(())
}

#[tokio::test]
async fn native_tos_resumes_durable_parts_and_rejects_changed_replay_bytes() -> anyhow::Result<()> {
    use crate::{
        model::*,
        queue::Queue,
        upload::{Checkpoint, Command, Journal, Part, Request},
    };
    use object_store::local::LocalFileSystem;
    struct JournalFixture {
        queue: Arc<Queue>,
        lease: Lease,
        fail_index: Option<u32>,
    }
    impl JournalFixture {
        fn command(&self, command: Command) -> anyhow::Result<Option<Checkpoint>> {
            self.queue.upload(
                &Request {
                    task_id: self.lease.task_id,
                    token: self.lease.token.clone(),
                    command,
                },
                101,
            )
        }
    }
    #[async_trait::async_trait]
    impl Journal for JournalFixture {
        async fn load(&self) -> anyhow::Result<Option<Checkpoint>> {
            self.command(Command::Load)
        }
        async fn begin(&self, id: &str, part_size: u64) -> anyhow::Result<Checkpoint> {
            Ok(self
                .command(Command::Begin {
                    upload_id: id.into(),
                    part_size,
                })?
                .unwrap())
        }
        async fn part(&self, id: &str, index: u32, part: &Part) -> anyhow::Result<()> {
            anyhow::ensure!(
                Some(index) != self.fail_index,
                "fixture lost acknowledgement"
            );
            self.command(Command::Part {
                upload_id: id.into(),
                index,
                part: part.clone(),
            })?;
            Ok(())
        }
        async fn reset(&self, id: &str) -> anyhow::Result<()> {
            self.command(Command::Reset {
                upload_id: id.into(),
            })?;
            Ok(())
        }
    }
    let temp = tempfile::tempdir()?;
    let root = temp.path().join("source");
    std::fs::create_dir(&root)?;
    let name = " resumed %2F & #; ";
    let data = vec![79u8; 20 * 1024 * 1024 + 11];
    std::fs::write(root.join(name), &data)?;
    let source: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new_with_prefix(&root)?);
    let object = crate::storage::list(&source).await?.remove(0);
    let config = Config::default();
    let task = Task {
        sum_refresh: false,
        expected_sum: None,
        transfer: Default::default(),
        config_digest: config.fingerprint()?,
        source: Endpoint {
            remote: None,
            root: root.to_str().unwrap().into(),
        },
        destination: Endpoint {
            remote: None,
            root: temp.path().join("target").to_str().unwrap().into(),
        },
        object,
        action: Action::Copy,
        destination_key: None,
    };
    let plan = Plan {
        inventory: None,
        transfer: Default::default(),
        config_digest: task.config_digest.clone(),
        source: task.source.clone(),
        destination: task.destination.clone(),
        tasks: vec![task.clone()],
        bytes: task.object.size,
        mode: Mode::Copy,
        source_key: None,
        destination_key: None,
        filters: None,
    };
    let db = temp.path().join("queue.db");
    let queue = Arc::new(Queue::open(&db, 1000, 3)?);
    queue.submit(&config, &plan)?;
    let lease = queue.claim_with(100, true, true)?.unwrap();
    let fixture = TosFixture::default();
    let destination: Arc<dyn ObjectStore> =
        Arc::new(NativeStore::new(operator(fixture.clone()), None));
    let mut credentials = Config::default();
    let ak = credentials
        .credentials
        .insert("test", "ak", "fixture-ak".into());
    let sk = credentials
        .credentials
        .insert("test", "sk", "fixture-sk".into());
    let token = credentials
        .credentials
        .insert("test", "token", "fixture-session".into());
    let service = ServiceConfig::TosNative {
        endpoint: "https://tos-cn-beijing.volces.com".into(),
        bucket: "bucket-test".into(),
        region: "cn-beijing".into(),
        access_key_env: ak,
        secret_key_env: sk,
        session_token_env: Some(token),
    };
    let backend = Arc::new(
        crate::tos_upload::TosMultipart::new(&credentials, &service)?
            .with_transport(HttpTransporter::new(fixture.clone())),
    );
    let path = Path::parse(format!("data/{name}"))?;
    let journal = JournalFixture {
        queue: queue.clone(),
        lease: lease.clone(),
        fail_index: Some(1),
    };
    assert!(
        crate::upload::copy(
            &task,
            source.clone(),
            destination.clone(),
            backend.clone(),
            path.clone(),
            &journal,
            Default::default()
        )
        .await
        .is_err()
    );
    assert!(
        !fixture
            .state
            .lock()
            .unwrap()
            .objects
            .contains_key(path.as_ref())
    );
    let checkpoint = journal.load().await?.unwrap();
    assert_eq!(checkpoint.parts.len(), 1);
    // A same-size rewrite with restored metadata must not reuse a different part.
    let original = std::fs::metadata(root.join(name))?.modified()?;
    let mut changed = data.clone();
    changed[0] ^= 1;
    std::fs::write(root.join(name), &changed)?;
    std::fs::File::options()
        .write(true)
        .open(root.join(name))?
        .set_modified(original)?;
    let mut same_snapshot = task.clone();
    same_snapshot.object = crate::storage::list(&source).await?.remove(0);
    assert!(
        crate::upload::copy(
            &same_snapshot,
            source.clone(),
            destination.clone(),
            backend.clone(),
            path.clone(),
            &journal,
            Default::default()
        )
        .await
        .unwrap_err()
        .to_string()
        .contains("acknowledged multipart part")
    );
    assert!(
        !fixture
            .state
            .lock()
            .unwrap()
            .objects
            .contains_key(path.as_ref())
    );
    std::fs::write(root.join(name), &data)?;
    std::fs::File::options()
        .write(true)
        .open(root.join(name))?
        .set_modified(original)?;
    let mut restored = task.clone();
    restored.object = crate::storage::list(&source).await?.remove(0);
    // Reopen SQLite, then create another journal owner. The acknowledged first
    // part is read and hashed again, but is not uploaded a second time.
    drop(journal);
    drop(queue);
    let queue = Arc::new(Queue::open(&db, 1000, 3)?);
    let journal = JournalFixture {
        queue,
        lease,
        fail_index: None,
    };
    let receipt = crate::upload::copy(
        &restored,
        source,
        destination.clone(),
        backend,
        path.clone(),
        &journal,
        Default::default(),
    )
    .await?;
    assert_eq!(receipt.sha256, hex::encode(Sha256::digest(&data)));
    assert_eq!(
        destination
            .get(&Path::parse(name)?)
            .await?
            .bytes()
            .await?
            .as_ref(),
        data
    );
    assert!(journal.load().await?.is_none());
    let state = fixture.state.lock().unwrap();
    assert_eq!(state.part_sizes.iter().filter(|(n, _)| *n == 1).count(), 1);
    assert_eq!(state.part_sizes.iter().filter(|(n, _)| *n == 2).count(), 2);
    assert!(state.uploads.is_empty());
    Ok(())
}

#[tokio::test]
async fn native_tos_crypt_ciphertext_publication_and_plaintext_ranges() -> anyhow::Result<()> {
    let fixture = TosFixture::default();
    let native: Arc<dyn ObjectStore> = Arc::new(NativeStore::new(operator(fixture.clone()), None));
    let spec: crate::crypt::CryptConfig = serde_json::from_value(
        serde_json::json!({"remote":"native:data","password_env":"unused-test-reference"}),
    )?;
    let cipher = Arc::new(crate::crypt_cipher::Cipher::new("", "")?);
    let store = crate::crypt_store::CryptStore::new(
        native,
        spec.clone(),
        cipher.clone(),
        crate::model::Endpoint {
            remote: Some("native".into()),
            root: "data".into(),
        },
    );
    let key = Path::parse(" 中文 %2F #; ")?;
    store.put(&key, "previous plaintext".into()).await?;
    let bytes = (0..(8 * 1024 * 1024 + 65537))
        .map(|i| (i % 251) as u8)
        .collect::<Vec<_>>();
    let mut upload = store.put_multipart(&key).await?;
    upload.put_part(bytes.clone().into()).await?;
    assert_eq!(
        store.get(&key).await?.bytes().await?.as_ref(),
        b"previous plaintext"
    );
    upload.complete().await?;
    let encoded = cipher.path(key.as_ref(), false, false, &spec)?;
    {
        let state = fixture.state.lock().unwrap();
        let encrypted = state.objects.get(&format!("data/{encoded}")).unwrap();
        assert!(encrypted.starts_with(b"RCLONE\0\0"));
        assert!(!encrypted.windows(100).any(|block| block == &bytes[..100]));
        assert!(state.part_sizes.len() >= 2);
        assert!(state.checked_signatures > 0);
    }
    assert_eq!(
        store
            .get_opts(
                &key,
                GetOptions {
                    range: Some(GetRange::Bounded(65530..65545)),
                    ..Default::default()
                }
            )
            .await?
            .bytes()
            .await?
            .as_ref(),
        &bytes[65530..65545]
    );
    assert_eq!(
        store.get(&key).await?.bytes().await?.as_ref(),
        bytes.as_slice()
    );
    Ok(())
}

#[tokio::test]
async fn native_tos_stored_md5_uses_signed_head_and_preserves_missing_hash_semantics()
-> anyhow::Result<()> {
    use base64::Engine;
    let fixture = TosFixture::default();
    let store: Arc<dyn ObjectStore> = Arc::new(NativeStore::new(operator(fixture.clone()), None));
    let key = Path::parse("stored %2F 中文 ")?;
    let bytes = b"native checksum fixture";
    store.put(&key, bytes.as_slice().into()).await?;
    let object = crate::storage::snapshot(store.head(&key).await?);
    let initial = fixture.state.lock().unwrap().operations.len();
    // This fixture intentionally uses SHA-256 ETags, which cannot stand in for MD5.
    assert!(crate::stored_hash::remote(&store, &object).await?.is_none());
    let md5 = md5::Md5::digest(bytes);
    fixture.state.lock().unwrap().md5_metadata =
        Some(base64::engine::general_purpose::STANDARD.encode(md5));
    assert_eq!(
        crate::stored_hash::remote(&store, &object).await?,
        Some(hex::encode(md5))
    );
    fixture.state.lock().unwrap().md5_metadata = Some("invalid base64".into());
    assert!(crate::stored_hash::remote(&store, &object).await?.is_none());
    let state = fixture.state.lock().unwrap();
    assert!(
        state.operations[initial..]
            .iter()
            .all(|op| op.starts_with("HEAD "))
    );
    assert!(state.checked_signatures >= initial + 3);
    Ok(())
}

#[tokio::test]
async fn native_tos_metadata_time_update_and_multipart_attributes_are_tos4_signed()
-> anyhow::Result<()> {
    use object_store::{Attribute, Attributes, PutMultipartOptions, multipart::MultipartStore};
    let fixture = TosFixture::default();
    let key = "prefix/中文 %2F #.bin";
    fixture
        .state
        .lock()
        .unwrap()
        .objects
        .insert(key.into(), b"data".to_vec());
    let mut config = Config::default();
    let ak = config.credentials.insert("time", "ak", "fixture-ak".into());
    let sk = config.credentials.insert("time", "sk", "fixture-sk".into());
    let token = config
        .credentials
        .insert("time", "token", "fixture-session".into());
    let service = ServiceConfig::TosNative {
        endpoint: "https://tos-cn-beijing.volces.com".into(),
        bucket: "bucket-test".into(),
        region: "cn-beijing".into(),
        access_key_env: ak,
        secret_key_env: sk,
        session_token_env: Some(token),
    };
    let backend = crate::tos_upload::TosMultipart::new(&config, &service)?
        .with_transport(HttpTransporter::new(fixture.clone()));
    for i in 0..3 {
        fixture
            .state
            .lock()
            .unwrap()
            .objects
            .insert(format!("other items/{i}"), vec![i]);
    }
    let (page, cursor) = backend.list_page("other items/", None).await?;
    assert_eq!(page.objects.len(), 2);
    assert_eq!(cursor.as_deref(), Some("2"));
    let (page, cursor) = backend.list_page("other items/", cursor.as_deref()).await?;
    assert!(cursor.is_none());
    assert_eq!(page.objects[0].location.as_ref(), "other items/2");
    let object = crate::model::Snapshot {
        key: "中文 %2F #.bin".into(),
        size: 4,
        modified: "2025-01-01T00:00:00Z".into(),
        etag: Some(format!("\"{}\"", hex::encode(Sha256::digest(b"data")))),
        version: None,
    };
    backend
        .set_time(
            &crate::model::Endpoint {
                remote: Some("native".into()),
                root: "prefix".into(),
            },
            &object,
            "2023-11-14T22:13:20.123456789Z",
        )
        .await?;
    assert_eq!(fixture.state.lock().unwrap().objects[key], b"data");
    assert_eq!(
        fixture.state.lock().unwrap().time_metadata.as_deref(),
        Some("1700000000.123456789")
    );
    let mut attributes = Attributes::new();
    attributes.insert(Attribute::Metadata("mtime".into()), "1700000000.1".into());
    attributes.insert(
        Attribute::Metadata("md5chksum".into()),
        "fixture-md5".into(),
    );
    let upload = backend
        .create_multipart_opts(
            &Path::parse(key)?,
            PutMultipartOptions {
                attributes,
                ..Default::default()
            },
        )
        .await?;
    backend.abort_multipart(&Path::parse(key)?, &upload).await?;
    let state = fixture.state.lock().unwrap();
    assert_eq!(state.time_metadata.as_deref(), Some("1700000000.1"));
    assert_eq!(state.metadata_updates, 1);
    assert_eq!(state.checked_signatures, 5);
    Ok(())
}
