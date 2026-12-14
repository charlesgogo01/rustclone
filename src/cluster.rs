use crate::{
    model::*,
    queue::{Queue, now_ms},
    storage::Config,
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, Request, State},
    http::{HeaderMap, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::{Deserialize, Serialize};
use std::{net::SocketAddr, sync::Arc, time::Duration};

#[derive(Clone)]
struct App {
    local_job: Option<String>,
    queue: Arc<Queue>,
    config: Config,
    token: Arc<String>,
    control: crate::live::Control,
    scans: Arc<crate::pipeline::Scans>,
}

type ApiResult<T> = std::result::Result<Json<T>, (StatusCode, String)>;
fn internal(e: impl std::fmt::Display) -> (StatusCode, String) {
    (StatusCode::BAD_REQUEST, e.to_string())
}

async fn auth(State(app): State<App>, req: Request, next: Next) -> Response {
    let expected = format!("Bearer {}", app.token);
    if req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        != Some(expected.as_str())
    {
        return (StatusCode::UNAUTHORIZED, "authentication required").into_response();
    }
    next.run(req).await
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Submit {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub streaming: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub list_directory: Option<crate::listdir::Spec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inventory: Option<crate::inventory::Spec>,
    #[serde(default, skip_serializing_if = "crate::comparison::Spec::inactive")]
    pub transfer: crate::comparison::Spec,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub native_crypt: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub crypt_config_digest: Option<String>,
    #[serde(default)]
    pub filters: crate::filter::Spec,
    pub source: String,
    pub destination: String,
    pub mode: Mode,
}
pub type Submitted = crate::manifest::Submitted;
#[derive(Debug, Serialize, Deserialize)]
pub struct Claimed {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub prefetched: Vec<Lease>,
    pub lease: Option<Lease>,
    pub lease_ms: i64,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Report {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check_result: Option<crate::checking::Observation>,
    pub task_id: i64,
    pub token: String,
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub receipt: Option<CopyReceipt>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub comparison_receipt: Option<crate::comparison::Receipt>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub skipped: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct Cancel {
    pub workers_stopped: bool,
}

async fn cancel(
    State(app): State<App>,
    Path(id): Path<String>,
    Json(input): Json<Cancel>,
) -> ApiResult<bool> {
    app.queue
        .cancel(&id, input.workers_stopped)
        .map_err(internal)?;
    Ok(Json(true))
}

async fn submit(
    State(app): State<App>,
    headers: HeaderMap,
    Json(input): Json<Submit>,
) -> ApiResult<Submitted> {
    let crypt = app.config.uses_crypt(&input.source).map_err(internal)?
        || app
            .config
            .uses_crypt(&input.destination)
            .map_err(internal)?;
    if crypt != input.native_crypt {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "native crypt requires a matching coordinator configuration and submission protocol 6"
                .into(),
        ));
    }
    if crypt
        && input.crypt_config_digest.as_deref()
            != Some(app.config.fingerprint().map_err(internal)?.as_str())
    {
        return Err((
            StatusCode::CONFLICT,
            "crypt configuration or encryption keys differ from the submitting client".into(),
        ));
    }
    if !crypt && input.crypt_config_digest.is_some() {
        return Err((
            StatusCode::BAD_REQUEST,
            "crypt fingerprint requires crypt endpoints".into(),
        ));
    }
    if (input.streaming || input.list_directory.is_some())
        && headers
            .get("x-rustclone-submission")
            .is_none_or(|v| v != "19")
    {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "streaming/list-directory submission protocol 19 required".into(),
        ));
    }
    let submission = headers
        .get("x-rustclone-submission")
        .and_then(|v| v.to_str().ok());
    if input.transfer.file_jobs.is_some() && !matches!(submission, Some("18" | "19")) {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "filecopy submission protocol 18 required".into(),
        ));
    }
    if (input.inventory.is_some() || input.transfer.obs) && !matches!(submission, Some("17" | "19"))
    {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "inventory/OBS submission protocol 17 required".into(),
        ));
    }
    if input.transfer.extended_hashes && !matches!(submission, Some("16" | "17" | "18" | "19")) {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "extended SUM submission protocol 16 required".into(),
        ));
    }
    if input.transfer.native_default && !matches!(submission, Some("15" | "17" | "18" | "19")) {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "default comparison submission protocol 15 required".into(),
        ));
    }
    if input
        .transfer
        .check
        .as_ref()
        .is_some_and(|s| s.checkfile.is_some())
        && !matches!(submission, Some("14" | "16" | "17" | "18" | "19"))
    {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "SUM submission protocol 14 required".into(),
        ));
    }
    if input.transfer.check.as_ref().is_some_and(|s| s.reports)
        && !matches!(
            submission,
            Some("13" | "14" | "15" | "16" | "17" | "18" | "19")
        )
    {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "check report submission protocol 13 required".into(),
        ));
    }
    if input
        .transfer
        .check
        .as_ref()
        .is_some_and(|s| s.hash.is_some())
    {
        return Err((
            StatusCode::BAD_REQUEST,
            "check hash capability is resolved by the coordinator".into(),
        ));
    }
    if input.transfer.check.is_some() && input.mode != Mode::Check {
        return Err((
            StatusCode::BAD_REQUEST,
            "check policies require check mode".into(),
        ));
    }
    if input.transfer.check.is_some()
        && !matches!(
            submission,
            Some("12" | "13" | "14" | "15" | "16" | "17" | "18" | "19")
        )
    {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "check submission protocol 12 required".into(),
        ));
    }
    if input.transfer.update_comparison.is_some() {
        return Err((
            StatusCode::BAD_REQUEST,
            "update comparison settings are resolved by the coordinator".into(),
        ));
    }
    if input.transfer.cloud_hashes && !(input.transfer.stored_hashes && input.transfer.checksum) {
        return Err((
            StatusCode::BAD_REQUEST,
            "cloud hashes require stored checksum semantics".into(),
        ));
    }
    if input.transfer.cloud_hashes
        && !matches!(
            submission,
            Some("11" | "12" | "13" | "14" | "15" | "16" | "17" | "18" | "19")
        )
    {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "cloud hash submission protocol 11 required".into(),
        ));
    }
    if input.transfer.stored_hashes && !input.transfer.checksum {
        return Err((
            StatusCode::BAD_REQUEST,
            "stored hash semantics require checksum policy".into(),
        ));
    }
    if input.transfer.stored_hashes
        && !matches!(
            submission,
            Some("10" | "11" | "12" | "13" | "14" | "15" | "16" | "17" | "18" | "19")
        )
    {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "stored hash submission protocol 10 required".into(),
        ));
    }
    if input.transfer.extended()
        && !matches!(
            submission,
            Some("9" | "10" | "11" | "12" | "13" | "14" | "15" | "16" | "17" | "18" | "19")
        )
    {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "comparison submission protocol 9 required".into(),
        ));
    }
    if input.transfer.update
        && !matches!(
            submission,
            Some("8" | "9" | "10" | "11" | "12" | "13" | "14" | "15" | "16" | "17" | "18" | "19")
        )
    {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "update submission protocol 8 required".into(),
        ));
    }
    if input.transfer.active()
        && !matches!(
            submission,
            Some(
                "7" | "8"
                    | "9"
                    | "10"
                    | "11"
                    | "12"
                    | "13"
                    | "14"
                    | "15"
                    | "16"
                    | "17"
                    | "18"
                    | "19"
            )
        )
    {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "transfer policy submission protocol 7 required".into(),
        ));
    }
    if crypt
        && !matches!(
            submission,
            Some(
                "6" | "7"
                    | "8"
                    | "9"
                    | "10"
                    | "11"
                    | "12"
                    | "13"
                    | "14"
                    | "15"
                    | "16"
                    | "17"
                    | "18"
                    | "19"
            )
        )
    {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "native crypt submission protocol 6 required".into(),
        ));
    }
    if input.filters.advanced()
        && !matches!(
            submission,
            Some(
                "5" | "6"
                    | "7"
                    | "8"
                    | "9"
                    | "10"
                    | "11"
                    | "12"
                    | "13"
                    | "14"
                    | "15"
                    | "16"
                    | "17"
                    | "18"
                    | "19"
            )
        )
    {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "age/hash filter submission protocol 5 required".into(),
        ));
    }
    if input.mode.is_move()
        && !matches!(
            submission,
            Some(
                "4" | "5"
                    | "6"
                    | "7"
                    | "8"
                    | "9"
                    | "10"
                    | "11"
                    | "12"
                    | "13"
                    | "14"
                    | "15"
                    | "16"
                    | "17"
                    | "18"
                    | "19"
            )
        )
    {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "move submission protocol 4 required".into(),
        ));
    }
    if input.filters.active()
        && !matches!(
            submission,
            Some(
                "3" | "4"
                    | "5"
                    | "6"
                    | "7"
                    | "8"
                    | "9"
                    | "10"
                    | "11"
                    | "12"
                    | "13"
                    | "14"
                    | "15"
                    | "16"
                    | "17"
                    | "18"
                    | "19"
            )
        )
    {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "filtered submission protocol 3 required".into(),
        ));
    }
    if app.queue.pg.is_some() && input.mode == Mode::Check {
        return Err((
            StatusCode::BAD_REQUEST,
            "PostgreSQL queue currently supports migration jobs; use SQLite for check/SUM".into(),
        ));
    }
    let mut config = app.config.clone();
    config.filter = crate::filter::Filter::new(input.filters).map_err(internal)?;
    config.transfer = input.transfer;
    config.inventory = input.inventory;
    config.list_directory = input.list_directory;
    config.streaming = input.streaming;
    if config.streaming {
        if input.mode == Mode::Check {
            return Err((
                StatusCode::BAD_REQUEST,
                "use completed-scan check submissions".into(),
            ));
        }
        let (submitted, task) = crate::pipeline::start(
            app.queue.clone(),
            config,
            &input.source,
            &input.destination,
            input.mode,
        )
        .await
        .map_err(internal)?;
        app.scans.register(task);
        return Ok(Json(submitted));
    }
    if config.list_directory.is_some() {
        return Err((
            StatusCode::BAD_REQUEST,
            "list-directory submissions require streaming".into(),
        ));
    }
    if config.transfer.file_jobs.is_some() {
        return crate::filecopy::submit(
            app.queue.clone(),
            config,
            &input.source,
            &input.destination,
            input.mode,
        )
        .await
        .map(Json)
        .map_err(internal);
    }
    crate::manifest::submit(
        app.queue.clone(),
        config,
        &input.source,
        &input.destination,
        input.mode,
    )
    .await
    .map(Json)
    .map_err(internal)
}
async fn metrics(State(app): State<App>) -> Response {
    match tokio::task::spawn_blocking(move || app.queue.metrics()).await {
        Ok(Ok(body)) => (
            [(
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            )],
            body,
        )
            .into_response(),
        _ => (StatusCode::SERVICE_UNAVAILABLE, "queue metrics unavailable").into_response(),
    }
}
async fn status(State(app): State<App>, Path(id): Path<String>) -> ApiResult<JobStatus> {
    app.queue.status(&id).map(Json).map_err(internal)
}
async fn retry(State(app): State<App>, Path(id): Path<String>) -> ApiResult<bool> {
    app.queue.retry(&id).map_err(internal)?;
    Ok(Json(true))
}
fn worker_features(
    headers: &HeaderMap,
) -> Result<crate::queue::WorkerFeatures, (StatusCode, String)> {
    let protocol = headers
        .get("x-rustclone-protocol")
        .and_then(|v| v.to_str().ok());
    if !matches!(protocol, Some("2" | "3" | "4")) {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "worker protocol 2, 3 or 4 required; move tasks require 3, durable multipart requires 4".into(),
        ));
    }
    Ok(crate::queue::WorkerFeatures {
        local_rename: headers
            .get("x-rustclone-local-rename")
            .is_some_and(|v| v == "1"),
        file_jobs: headers
            .get("x-rustclone-file-jobs")
            .is_some_and(|v| v == "1"),
        obs: headers.get("x-rustclone-obs").is_some_and(|v| v == "1"),
        extended_hashes: headers
            .get("x-rustclone-extended-hashes")
            .is_some_and(|v| v == "1"),
        default_comparison: headers
            .get("x-rustclone-default-comparison")
            .is_some_and(|v| v == "1"),
        sum_checks: headers
            .get("x-rustclone-sum-checks")
            .is_some_and(|v| v == "1"),
        check_reports: headers
            .get("x-rustclone-check-reports")
            .is_some_and(|v| v == "1"),
        check: headers.get("x-rustclone-check").is_some_and(|v| v == "1"),
        moves: protocol != Some("2"),
        resume: protocol == Some("4"),
        crypt: headers.get("x-rustclone-crypt").is_some_and(|v| v == "1"),
        transfer: headers
            .get("x-rustclone-transfer")
            .is_some_and(|v| v == "1"),
        update: headers.get("x-rustclone-update").is_some_and(|v| v == "1"),
        comparison: headers
            .get("x-rustclone-comparison")
            .is_some_and(|v| v == "1"),
        stored_hashes: headers
            .get("x-rustclone-stored-hashes")
            .is_some_and(|v| v == "1"),
        cloud_hashes: headers
            .get("x-rustclone-cloud-hashes")
            .is_some_and(|v| v == "1"),
    })
}
#[derive(Debug, Serialize, Deserialize)]
struct PartitionClaimed {
    leases: Vec<Lease>,
    lease_ms: i64,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LeaseKey {
    task_id: i64,
    token: String,
}
async fn claim(State(app): State<App>, headers: HeaderMap) -> ApiResult<Claimed> {
    if app.config.strict_fencing
        && headers
            .get("x-rustclone-publication")
            .is_none_or(|v| v != "1")
    {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "publication protocol 1 required".into(),
        ));
    }
    let features = worker_features(&headers)?;
    let mut leases = app
        .queue
        .claim_partition_for(
            now_ms(),
            features,
            features.file_jobs
                && !app.control.configured
                && !headers.contains_key("x-rustclone-live"),
            app.local_job.as_deref(),
        )
        .map_err(internal)?
        .into_iter();
    Ok(Json(Claimed {
        lease: leases.next(),
        prefetched: leases.collect(),
        lease_ms: app.queue.lease_ms,
    }))
}
async fn partition(State(app): State<App>, headers: HeaderMap) -> ApiResult<PartitionClaimed> {
    if app.config.strict_fencing
        && headers
            .get("x-rustclone-publication")
            .is_none_or(|v| v != "1")
    {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "publication protocol 1 required".into(),
        ));
    }
    let features = worker_features(&headers)?;
    if !features.file_jobs {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "filecopy worker feature required".into(),
        ));
    }
    Ok(Json(PartitionClaimed {
        leases: app
            .queue
            .claim_partition_for(
                now_ms(),
                features,
                !app.control.configured && !headers.contains_key("x-rustclone-live"),
                app.local_job.as_deref(),
            )
            .map_err(internal)?,
        lease_ms: app.queue.lease_ms,
    }))
}
async fn partition_heartbeat(
    State(app): State<App>,
    Json(keys): Json<Vec<LeaseKey>>,
) -> ApiResult<Vec<bool>> {
    if keys.is_empty() || keys.len() > 128 {
        return Err((
            StatusCode::BAD_REQUEST,
            "heartbeat partition must contain 1..=128 leases".into(),
        ));
    }
    let now = now_ms();
    app.queue
        .heartbeat_partition(
            keys.iter().map(|key| (key.task_id, key.token.as_str())),
            now,
        )
        .map(Json)
        .map_err(internal)
}
#[derive(Deserialize, Default)]
struct RuntimeQuery {
    #[serde(default)]
    worker_id: String,
}
#[derive(Debug, Serialize, Deserialize)]
struct RuntimeReply {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    adaptive: Option<crate::adaptive::Policy>,
    configured: bool,
    worker_transfers: Option<usize>,
    worker_override: Option<usize>,
    job_transfers: Option<usize>,
}
#[derive(Deserialize, Default)]
struct InputCursor {
    #[serde(default)]
    after: String,
}
async fn input_files(
    State(app): State<App>,
    Path(id): Path<String>,
    Query(cursor): Query<InputCursor>,
) -> ApiResult<serde_json::Value> {
    if cursor.after.len() > 256 {
        return Err((StatusCode::BAD_REQUEST, "input cursor too long".into()));
    }
    app.queue
        .inputs_page(&id, &cursor.after)
        .map(Json)
        .map_err(internal)
}
async fn runtime_limits(
    State(app): State<App>,
    Query(query): Query<RuntimeQuery>,
) -> ApiResult<RuntimeReply> {
    if query.worker_id.len() > 256 {
        return Err((StatusCode::BAD_REQUEST, "worker id too long".into()));
    }
    let settings = app.control.settings();
    Ok(Json(RuntimeReply {
        adaptive: settings.adaptive.clone(),
        configured: app.control.configured,
        worker_transfers: settings.worker_transfers,
        worker_override: settings.worker(&query.worker_id),
        job_transfers: settings.job_transfers,
    }))
}
async fn release(State(app): State<App>, Json(key): Json<LeaseKey>) -> ApiResult<bool> {
    app.queue
        .release(key.task_id, &key.token, now_ms())
        .map(Json)
        .map_err(internal)
}
async fn publish(State(app): State<App>, Json(key): Json<LeaseKey>) -> ApiResult<bool> {
    if !app
        .queue
        .publish(key.task_id, &key.token, now_ms())
        .map_err(internal)?
    {
        return Err((StatusCode::CONFLICT, "publication lease lost".into()));
    }
    Ok(Json(true))
}

// The permit is requested by the executing future at the mutation point.
// Direct library calls do not have a coordinator or a lease.
tokio::task_local! { static WRITER: (Client, LeaseKey); }
pub(crate) async fn before_publish() -> Result<()> {
    if let Ok((client, key)) = WRITER.try_with(|(c, k)| {
        (
            c.clone(),
            LeaseKey {
                task_id: k.task_id,
                token: k.token.clone(),
            },
        )
    }) {
        let path = if client.fencing {
            "/v1/publish"
        } else {
            "/v1/heartbeat"
        };
        ensure!(
            client.post::<_, bool>(path, &key).await?,
            "publication refused"
        );
    }
    Ok(())
}

async fn heartbeat(State(app): State<App>, Json(input): Json<Report>) -> ApiResult<bool> {
    if !app
        .queue
        .heartbeat(input.task_id, &input.token, now_ms())
        .map_err(internal)?
    {
        return Err((StatusCode::CONFLICT, "lease lost".into()));
    }
    Ok(Json(true))
}
async fn finish(State(app): State<App>, Json(input): Json<Report>) -> ApiResult<bool> {
    if !app
        .queue
        .finish_outcome(
            input.task_id,
            &input.token,
            input.error.as_deref(),
            &crate::comparison::Outcome {
                check_result: input.check_result,
                receipt: input.receipt,
                comparison_receipt: input.comparison_receipt,
                skipped: input.skipped,
            },
            now_ms(),
        )
        .map_err(internal)?
    {
        return Err((StatusCode::CONFLICT, "lease lost".into()));
    }
    Ok(Json(true))
}
#[derive(Deserialize)]
struct CheckCursor {
    #[serde(default)]
    after: i64,
    generation: Option<u64>,
}
async fn checks(
    State(app): State<App>,
    Path(id): Path<String>,
    Query(cursor): Query<CheckCursor>,
) -> ApiResult<crate::checking::Page> {
    Ok(Json(
        app.queue
            .check_page(&id, cursor.after, cursor.generation)
            .map_err(internal)?,
    ))
}

async fn upload(
    State(app): State<App>,
    headers: HeaderMap,
    Json(input): Json<crate::upload::Request>,
) -> ApiResult<Option<crate::upload::Checkpoint>> {
    if headers
        .get("x-rustclone-protocol")
        .and_then(|v| v.to_str().ok())
        != Some("4")
    {
        return Err((
            StatusCode::UPGRADE_REQUIRED,
            "resumable worker protocol 4 required".into(),
        ));
    }
    app.queue
        .upload(&input, now_ms())
        .map(Json)
        .map_err(internal)
}

pub fn router(queue: Arc<Queue>, config: Config, token: String) -> Router {
    let control =
        crate::live::Control::new(Default::default(), false).expect("default limits valid");
    router_controlled(
        queue,
        config,
        token,
        control,
        Arc::new(crate::pipeline::Scans::default()),
        None,
    )
}
pub(crate) fn router_controlled(
    queue: Arc<Queue>,
    config: Config,
    token: String,
    control: crate::live::Control,
    scans: Arc<crate::pipeline::Scans>,
    local_job: Option<String>,
) -> Router {
    let app = App {
        local_job,
        queue,
        config,
        token: Arc::new(token),
        control,
        scans,
    };
    Router::new()
        .route(
            "/v1/capabilities",
            get(|State(app):State<App>| async move {
                Json(serde_json::json!({"submission_protocol":3,"worker_protocol":2,"move_submission_protocol":4,"move_worker_protocol":3,"advanced_filter_submission_protocol":5,"resumable_upload_protocol":1,"resumable_worker_protocol":4,"crypt_submission_protocol":6,"crypt_worker_feature":1,"transfer_submission_protocol":7,"transfer_worker_feature":1,"update_submission_protocol":8,"update_worker_feature":1,"comparison_submission_protocol":9,"comparison_worker_feature":1,"stored_hash_submission_protocol":10,"stored_hash_worker_feature":1,"cloud_hash_submission_protocol":11,"cloud_hash_worker_feature":1,"check_submission_protocol":if app.queue.pg.is_none(){12}else{0},"check_worker_feature":1,"check_report_submission_protocol":if app.queue.pg.is_none(){13}else{0},"check_report_worker_feature":1,"check_report_export_protocol":if app.queue.pg.is_none(){1}else{0},"sum_submission_protocol":if app.queue.pg.is_none(){14}else{0},"sum_worker_feature":1,"default_comparison_submission_protocol":15,"default_comparison_worker_feature":1,"extended_hash_submission_protocol":16,"extended_hash_worker_feature":1,"inventory_submission_protocol":17,"obs_submission_protocol":17,"obs_worker_feature":1,"filecopy_submission_protocol":18,"filecopy_worker_feature":1,"filecopy_partition_protocol":1,"streaming_submission_protocol":19,"list_directory_submission_protocol":19,"live_concurrency_protocol":1,"publication_protocol":if app.config.strict_fencing {1}else{0}, "queue_backend":if app.queue.pg.is_some(){"postgres"}else{"sqlite"}}))
            }),
        )
        .route("/metrics",get(metrics))
        .route("/v1/jobs", post(submit))
        .route("/v1/runtime", get(runtime_limits))
        .route("/v1/release", post(release))
        .route("/v1/jobs/{id}", get(status))
        .route("/v1/jobs/{id}/inputs",get(input_files))
        .route("/v1/jobs/{id}/retry", post(retry))
        .route("/v1/jobs/{id}/cancel", post(cancel))
        .route("/v1/jobs/{id}/checks", get(checks))
        .route("/v1/upload", post(upload))
        .route("/v1/claim", post(claim))
        .route("/v1/filecopy/claim", post(partition))
        .route("/v1/filecopy/heartbeat", post(partition_heartbeat))
        .route("/v1/publish",post(publish))
        .route("/v1/heartbeat", post(heartbeat))
        .route("/v1/finish", post(finish))
        .layer(DefaultBodyLimit::max(64 * 1024))
        .layer(middleware::from_fn_with_state(app.clone(), auth))
        .with_state(app)
}

pub async fn serve(
    address: SocketAddr,
    queue: Arc<Queue>,
    config: Config,
    token: String,
) -> Result<()> {
    ensure!(
        token.len() >= 16,
        "cluster token must contain at least 16 characters"
    );
    let _ownership = queue.coordinator_lock()?;
    let listener = tokio::net::TcpListener::bind(address).await?;
    let recovery = queue.clone();
    let recovery_config = config.clone();
    tokio::task::spawn_blocking(move || recovery.recover(&recovery_config)).await??;
    let (control, watch) = crate::live::Control::start(
        config.runtime_file.clone(),
        config.runtime.clone(),
        Some(queue.clone()),
    )
    .await?;
    let scans = Arc::new(crate::pipeline::Scans::default());
    if config.resume_scans {
        crate::resume::restart(queue.clone(), &config, &scans)?;
    }
    eprintln!("coordinator listening on {}", listener.local_addr()?);
    crate::daemon::ready()?;
    let result = axum::serve(
        listener,
        router_controlled(queue, config, token, control, scans.clone(), None),
    )
    .with_graceful_shutdown(crate::live::shutdown_signal())
    .await;
    scans.stop().await;
    if let Some(watch) = watch {
        watch.abort();
    }
    result?;
    Ok(())
}

#[derive(Clone)]
pub struct Client {
    client: reqwest::Client,
    url: String,
    token: String,
    resumable: bool,
    crypt: bool,
    transfer: bool,
    update: bool,
    comparison: bool,
    stored_hashes: bool,
    cloud_hashes: bool,
    check: bool,
    check_reports: bool,
    sum_checks: bool,
    default_comparison: bool,
    extended_hashes: bool,
    obs: bool,
    file_jobs: bool,
    live: bool,
    unbatched: bool,
    fencing: bool,
}
impl Client {
    pub fn new(url: &str, token: String) -> Result<Self> {
        let url_parsed = reqwest::Url::parse(url)?;
        ensure!(
            matches!(url_parsed.scheme(), "http" | "https"),
            "coordinator must use HTTP(S)"
        );
        ensure!(
            token.len() >= 16,
            "cluster token must contain at least 16 characters"
        );
        Ok(Self {
            client: reqwest::Client::builder()
                .default_headers(reqwest::header::HeaderMap::from_iter([(
                    reqwest::header::HeaderName::from_static("x-rustclone-protocol"),
                    reqwest::header::HeaderValue::from_static("3"),
                )]))
                .timeout(Duration::from_secs(30))
                .build()?,
            url: url.trim_end_matches('/').into(),
            token,
            resumable: false,
            crypt: false,
            transfer: false,
            update: false,
            comparison: false,
            stored_hashes: false,
            cloud_hashes: false,
            check: false,
            check_reports: false,
            sum_checks: false,
            default_comparison: false,
            extended_hashes: false,
            obs: false,
            file_jobs: false,
            live: false,
            unbatched: false,
            fencing: false,
        })
    }
    pub(crate) async fn probe(self) -> Result<()> {
        self.negotiate_worker().await.map(|_| ())
    }
    async fn runtime(&self, id: &str) -> Result<RuntimeReply> {
        let response = self
            .client
            .get(format!("{}/v1/runtime", self.url))
            .query(&[("worker_id", id)])
            .bearer_auth(&self.token)
            .send()
            .await?;
        ensure!(
            response.status().is_success(),
            "runtime configuration request failed: {}",
            response.status()
        );
        Ok(response.json().await?)
    }
    async fn negotiate_worker(mut self) -> Result<Self> {
        let response = self
            .client
            .get(format!("{}/v1/capabilities", self.url))
            .bearer_auth(&self.token)
            .send()
            .await?;
        if response.status() == StatusCode::NOT_FOUND {
            return Ok(self);
        }
        ensure!(
            response.status().is_success(),
            "worker capability negotiation failed: {}",
            response.status()
        );
        let caps: serde_json::Value = response.json().await?;
        self.fencing = caps.get("publication_protocol").and_then(|v| v.as_u64()) == Some(1);
        self.live = caps
            .get("live_concurrency_protocol")
            .and_then(|v| v.as_u64())
            == Some(1);
        self.file_jobs = caps.get("filecopy_worker_feature").and_then(|v| v.as_u64()) == Some(1)
            && caps
                .get("filecopy_partition_protocol")
                .and_then(|v| v.as_u64())
                == Some(1);
        self.obs = caps.get("obs_worker_feature").and_then(|v| v.as_u64()) == Some(1);
        self.extended_hashes = caps
            .get("extended_hash_worker_feature")
            .and_then(|v| v.as_u64())
            == Some(1);
        self.default_comparison = caps
            .get("default_comparison_worker_feature")
            .and_then(|v| v.as_u64())
            == Some(1);
        self.sum_checks = caps.get("sum_worker_feature").and_then(|v| v.as_u64()) == Some(1);
        self.check_reports = caps
            .get("check_report_worker_feature")
            .and_then(|v| v.as_u64())
            == Some(1);
        self.check = caps.get("check_worker_feature").and_then(|v| v.as_u64()) == Some(1);
        self.cloud_hashes = caps
            .get("cloud_hash_worker_feature")
            .and_then(|v| v.as_u64())
            == Some(1);
        self.stored_hashes = caps
            .get("stored_hash_worker_feature")
            .and_then(|v| v.as_u64())
            == Some(1);
        self.comparison = caps
            .get("comparison_worker_feature")
            .and_then(|v| v.as_u64())
            == Some(1);
        self.update = caps.get("update_worker_feature").and_then(|v| v.as_u64()) == Some(1);
        self.transfer = caps.get("transfer_worker_feature").and_then(|v| v.as_u64()) == Some(1);
        self.crypt = caps.get("crypt_worker_feature").and_then(|v| v.as_u64()) == Some(1);
        self.resumable = caps
            .get("resumable_upload_protocol")
            .and_then(|v| v.as_u64())
            == Some(1)
            && caps
                .get("resumable_worker_protocol")
                .and_then(|v| v.as_u64())
                == Some(4);
        Ok(self)
    }
    async fn post<T: Serialize, R: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        input: &T,
    ) -> Result<R> {
        self.post_submission(path, input, "3").await
    }
    async fn post_submission<T: Serialize, R: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        input: &T,
        submission: &str,
    ) -> Result<R> {
        let mut request = self
            .client
            .post(format!("{}{path}", self.url))
            .bearer_auth(&self.token)
            .header("X-Rustclone-Submission", submission)
            .header("X-Rustclone-Local-Rename", "1")
            .header(
                "X-Rustclone-Protocol",
                if self.resumable { "4" } else { "3" },
            )
            .json(input);
        if self.fencing {
            request = request.header("X-Rustclone-Publication", "1");
        }
        if self.unbatched {
            request = request.header("X-Rustclone-Live", "1");
        }
        if self.file_jobs {
            request = request.header("X-Rustclone-File-Jobs", "1");
        }
        if self.obs {
            request = request.header("X-Rustclone-Obs", "1");
        }
        if self.extended_hashes {
            request = request.header("X-Rustclone-Extended-Hashes", "1");
        }
        if self.default_comparison {
            request = request.header("X-Rustclone-Default-Comparison", "1");
        }
        if self.sum_checks {
            request = request.header("X-Rustclone-Sum-Checks", "1");
        }
        if self.check_reports {
            request = request.header("X-Rustclone-Check-Reports", "1");
        }
        if self.check {
            request = request.header("X-Rustclone-Check", "1");
        }
        if self.cloud_hashes {
            request = request.header("X-Rustclone-Cloud-Hashes", "1");
        }
        if self.stored_hashes {
            request = request.header("X-Rustclone-Stored-Hashes", "1");
        }
        if self.comparison {
            request = request.header("X-Rustclone-Comparison", "1");
        }
        if self.update {
            request = request.header("X-Rustclone-Update", "1");
        }
        if self.transfer {
            request = request.header("X-Rustclone-Transfer", "1");
        }
        if self.crypt {
            request = request.header("X-Rustclone-Crypt", "1");
        }
        if path == "/v1/jobs" {
            request = request.timeout(Duration::from_secs(86400));
        }
        let response = request.send().await?;
        ensure!(
            response.status().is_success(),
            "coordinator {}: {}",
            response.status(),
            response.text().await?
        );
        Ok(response.json().await?)
    }
    pub async fn submit(&self, input: &Submit) -> Result<Submitted> {
        if input.streaming
            || input.list_directory.is_some()
            || input.inventory.is_some()
            || input.filters.active()
            || input.mode.is_move()
            || input.native_crypt
            || input.transfer.active()
        {
            let response = self
                .client
                .get(format!("{}/v1/capabilities", self.url))
                .bearer_auth(&self.token)
                .send()
                .await?;
            ensure!(
                response.status().is_success(),
                "coordinator does not advertise filtered submissions; upgrade it before submitting filters"
            );
            let capabilities: serde_json::Value = response.json().await?;
            if input.streaming || input.list_directory.is_some() {
                ensure!(
                    capabilities
                        .get("streaming_submission_protocol")
                        .and_then(|v| v.as_u64())
                        == Some(19),
                    "coordinator does not support streaming submission protocol 19"
                );
                if input.list_directory.is_some() {
                    ensure!(
                        capabilities
                            .get("list_directory_submission_protocol")
                            .and_then(|v| v.as_u64())
                            == Some(19),
                        "coordinator does not support list-directory input"
                    );
                }
            }
            if input.transfer.file_jobs.is_some() {
                ensure!(
                    capabilities
                        .get("filecopy_submission_protocol")
                        .and_then(|v| v.as_u64())
                        == Some(18),
                    "coordinator does not support filecopy submission protocol 18"
                );
            }
            if input.inventory.is_some() {
                ensure!(
                    capabilities
                        .get("inventory_submission_protocol")
                        .and_then(|v| v.as_u64())
                        == Some(17),
                    "coordinator does not support inventory submission protocol 17"
                );
            }
            if input.transfer.obs {
                ensure!(
                    capabilities
                        .get("obs_submission_protocol")
                        .and_then(|v| v.as_u64())
                        == Some(17),
                    "coordinator does not support OBS submission protocol 17"
                );
            }
            if input.transfer.extended_hashes {
                ensure!(
                    capabilities
                        .get("extended_hash_submission_protocol")
                        .and_then(|v| v.as_u64())
                        == Some(16),
                    "coordinator does not support extended SUM submission protocol 16"
                );
            }
            if input.transfer.native_default {
                ensure!(
                    capabilities
                        .get("default_comparison_submission_protocol")
                        .and_then(|v| v.as_u64())
                        == Some(15),
                    "coordinator does not support default comparison submission protocol 15"
                );
            }
            if input
                .transfer
                .check
                .as_ref()
                .is_some_and(|s| s.checkfile.is_some())
            {
                ensure!(
                    capabilities
                        .get("sum_submission_protocol")
                        .and_then(|v| v.as_u64())
                        == Some(14),
                    "coordinator does not support SUM submission protocol 14"
                );
            }
            if input.transfer.check.as_ref().is_some_and(|s| s.reports) {
                ensure!(
                    capabilities
                        .get("check_report_submission_protocol")
                        .and_then(|v| v.as_u64())
                        == Some(13),
                    "coordinator does not support check report submission protocol 13"
                );
            }
            if input.transfer.check.is_some() {
                ensure!(
                    capabilities
                        .get("check_submission_protocol")
                        .and_then(|v| v.as_u64())
                        == Some(12),
                    "coordinator does not support check submission protocol 12"
                );
            }
            if input.transfer.cloud_hashes {
                ensure!(
                    capabilities
                        .get("cloud_hash_submission_protocol")
                        .and_then(|v| v.as_u64())
                        == Some(11),
                    "coordinator does not support cloud hash submission protocol 11"
                );
            }
            if input.transfer.stored_hashes {
                ensure!(
                    capabilities
                        .get("stored_hash_submission_protocol")
                        .and_then(|v| v.as_u64())
                        == Some(10),
                    "coordinator does not support stored hash submission protocol 10"
                );
            }
            if input.transfer.extended() {
                ensure!(
                    capabilities
                        .get("comparison_submission_protocol")
                        .and_then(|v| v.as_u64())
                        == Some(9),
                    "coordinator does not support comparison submission protocol 9"
                );
            }
            if input.transfer.update {
                ensure!(
                    capabilities
                        .get("update_submission_protocol")
                        .and_then(|v| v.as_u64())
                        == Some(8),
                    "coordinator does not support update submission protocol 8"
                );
            }
            if input.transfer.active() {
                ensure!(
                    capabilities
                        .get("transfer_submission_protocol")
                        .and_then(|v| v.as_u64())
                        == Some(7),
                    "coordinator does not support transfer policy submission protocol 7"
                );
            }
            if input.native_crypt {
                ensure!(
                    capabilities
                        .get("crypt_submission_protocol")
                        .and_then(|v| v.as_u64())
                        == Some(6),
                    "coordinator does not support native crypt submission protocol 6"
                );
            }
            if input.filters.active() {
                ensure!(
                    capabilities
                        .get("submission_protocol")
                        .and_then(|v| v.as_u64())
                        == Some(3),
                    "coordinator does not support filtered submission protocol 3"
                );
            }
            if input.filters.advanced() {
                ensure!(
                    capabilities
                        .get("advanced_filter_submission_protocol")
                        .and_then(|v| v.as_u64())
                        == Some(5),
                    "coordinator does not support age/hash filter submission protocol 5"
                );
            }
            if input.mode.is_move() {
                ensure!(
                    capabilities
                        .get("move_submission_protocol")
                        .and_then(|v| v.as_u64())
                        == Some(4),
                    "coordinator does not support move submission protocol 4"
                );
            }
        }
        self.post_submission(
            "/v1/jobs",
            input,
            if input.streaming || input.list_directory.is_some() {
                "19"
            } else if input.transfer.file_jobs.is_some() {
                "18"
            } else if input.inventory.is_some() || input.transfer.obs {
                "17"
            } else if input.transfer.extended_hashes {
                "16"
            } else if input.transfer.native_default {
                "15"
            } else if input
                .transfer
                .check
                .as_ref()
                .is_some_and(|s| s.checkfile.is_some())
            {
                "14"
            } else if input.transfer.check.as_ref().is_some_and(|s| s.reports) {
                "13"
            } else if input.transfer.check.is_some() {
                "12"
            } else if input.transfer.cloud_hashes {
                "11"
            } else if input.transfer.stored_hashes {
                "10"
            } else if input.transfer.extended() {
                "9"
            } else if input.transfer.update {
                "8"
            } else if input.transfer.active() {
                "7"
            } else if input.native_crypt {
                "6"
            } else if input.filters.advanced() {
                "5"
            } else if input.mode.is_move() {
                "4"
            } else {
                "3"
            },
        )
        .await
    }
    pub async fn export_checks(&self, id: &str, files: &crate::check_reports::Files) -> Result<()> {
        use std::io::{BufRead, Seek, Write};
        let response = self
            .client
            .get(format!("{}/v1/capabilities", self.url))
            .bearer_auth(&self.token)
            .send()
            .await?;
        ensure!(
            response.status().is_success(),
            "coordinator does not advertise check report exports"
        );
        let caps: serde_json::Value = response.json().await?;
        ensure!(
            caps.get("check_report_export_protocol")
                .and_then(|v| v.as_u64())
                == Some(1),
            "coordinator does not support check report export protocol 1"
        );
        let mut spool = std::io::BufWriter::new(tempfile::tempfile()?);
        let mut after = 0i64;
        let mut generation = None;
        loop {
            let mut request = self
                .client
                .get(format!("{}/v1/jobs/{id}/checks", self.url))
                .bearer_auth(&self.token)
                .query(&[("after", after.to_string())]);
            if let Some(g) = generation {
                request = request.query(&[("generation", g)]);
            }
            let response = request.send().await?;
            ensure!(
                response.status().is_success(),
                "check report export failed: {}: {}",
                response.status(),
                response.text().await?
            );
            let page: crate::checking::Page = response.json().await?;
            ensure!(
                generation.is_none_or(|g| g == page.generation) && page.entries.len() <= 256,
                "invalid check report page"
            );
            generation = Some(page.generation);
            let mut last = after;
            for entry in &page.entries {
                ensure!(entry.task_id > last, "check report cursor did not advance");
                last = entry.task_id;
                serde_json::to_writer(&mut spool, entry)?;
                writeln!(spool)?;
            }
            if let Some(next) = page.next {
                ensure!(
                    next == last && next > after,
                    "invalid check report continuation"
                );
                after = next;
            } else {
                break;
            }
        }
        spool.flush()?;
        let mut spool = spool.into_inner().map_err(|e| e.into_error())?;
        spool.rewind()?;
        // Fetch every page before opening output paths. A retry or network failure
        // therefore cannot publish an incomplete set of file reports.
        let mut writer = files.open()?;
        for line in std::io::BufReader::new(spool).lines() {
            let entry: crate::checking::Entry = serde_json::from_str(&line?)?;
            writer.write(&entry.key, &entry.result)?;
        }
        writer.flush()?;
        Ok(())
    }
    pub async fn retry(&self, id: &str) -> Result<bool> {
        self.post(&format!("/v1/jobs/{id}/retry"), &()).await
    }

    pub async fn cancel(&self, id: &str, workers_stopped: bool) -> Result<bool> {
        self.post(
            &format!("/v1/jobs/{id}/cancel"),
            &Cancel { workers_stopped },
        )
        .await
    }
    pub async fn status(&self, id: &str) -> Result<JobStatus> {
        let response = self
            .client
            .get(format!("{}/v1/jobs/{id}", self.url))
            .bearer_auth(&self.token)
            .send()
            .await?;
        ensure!(
            response.status().is_success(),
            "coordinator {}: {}",
            response.status(),
            response.text().await?
        );
        Ok(response.json().await?)
    }
}

struct LeaseJournal {
    client: Client,
    task_id: i64,
    token: String,
}
impl LeaseJournal {
    async fn command(
        &self,
        command: crate::upload::Command,
    ) -> Result<Option<crate::upload::Checkpoint>> {
        self.client
            .post(
                "/v1/upload",
                &crate::upload::Request {
                    task_id: self.task_id,
                    token: self.token.clone(),
                    command,
                },
            )
            .await
    }
}
#[async_trait::async_trait]
impl crate::upload::Journal for LeaseJournal {
    async fn load(&self) -> Result<Option<crate::upload::Checkpoint>> {
        self.command(crate::upload::Command::Load).await
    }
    async fn begin(&self, id: &str, part_size: u64) -> Result<crate::upload::Checkpoint> {
        self.command(crate::upload::Command::Begin {
            upload_id: id.into(),
            part_size,
        })
        .await?
        .context("multipart checkpoint missing")
    }
    async fn part(&self, id: &str, index: u32, part: &crate::upload::Part) -> Result<()> {
        self.command(crate::upload::Command::Part {
            upload_id: id.into(),
            index,
            part: part.clone(),
        })
        .await?;
        Ok(())
    }
    async fn reset(&self, id: &str) -> Result<()> {
        self.command(crate::upload::Command::Reset {
            upload_id: id.into(),
        })
        .await?;
        Ok(())
    }
}

async fn handle_lease(
    config: &Config,
    client: &Client,
    lease: &Lease,
    lease_ms: i64,
) -> Result<()> {
    let journal = LeaseJournal {
        client: client.clone(),
        task_id: lease.task_id,
        token: lease.token.clone(),
    };
    let operation = crate::moving::execute_outcome(
        config,
        &lease.task,
        lease.receipt.as_ref(),
        lease.comparison_receipt.as_ref(),
        if client.resumable {
            Some(&journal)
        } else {
            None
        },
    );
    let operation = WRITER.scope(
        (
            client.clone(),
            LeaseKey {
                task_id: lease.task_id,
                token: lease.token.clone(),
            },
        ),
        operation,
    );
    tokio::pin!(operation);
    let mut interval = tokio::time::interval(Duration::from_millis((lease_ms / 3) as u64));
    interval.tick().await;
    let report = Report {
        check_result: None,
        task_id: lease.task_id,
        token: lease.token.clone(),
        error: None,
        receipt: None,
        comparison_receipt: None,
        skipped: false,
    };
    let result = loop {
        tokio::select! {
            outcome = &mut operation => break outcome,
            _ = interval.tick() => {
                // Fail closed. Do not keep transmitting if ownership cannot be confirmed.
                tokio::time::timeout(Duration::from_millis((lease_ms / 3) as u64), client.post::<_, bool>("/v1/heartbeat", &report)).await.context("heartbeat timed out")??;
            }
        }
    };
    let (mut outcome, mut error) = match result {
        Ok(outcome) => (outcome, None),
        Err(error) => (
            crate::comparison::Outcome::default(),
            Some(format!("{error:#}")),
        ),
    };
    if lease
        .task
        .transfer
        .check
        .as_ref()
        .is_some_and(|s| s.reports)
    {
        if outcome.check_result.is_none() {
            outcome.check_result = Some(crate::checking::Observation::error(&anyhow::anyhow!(
                error
                    .clone()
                    .unwrap_or_else(|| "structured check result missing".into())
            )));
        }
        error = outcome
            .check_result
            .as_ref()
            .and_then(|o| o.message.clone());
    }
    if error.is_none()
        && !outcome.skipped
        && matches!(lease.task.action, Action::Copy | Action::MoveCopy)
    {
        config.governor.transferred(lease.task.object.size);
    }
    if let Some(error) = &error {
        eprintln!("task {} attempt {}: {error}", lease.task_id, lease.attempt);
    }
    client
        .post::<_, bool>(
            "/v1/finish",
            &Report {
                check_result: outcome.check_result,
                error,
                receipt: outcome.receipt,
                comparison_receipt: outcome.comparison_receipt,
                skipped: outcome.skipped,
                ..report
            },
        )
        .await?;
    Ok(())
}

async fn handle_partition(
    config: &Config,
    client: &Client,
    leases: &[Lease],
    lease_ms: i64,
) -> Result<()> {
    let keys: Vec<_> = leases
        .iter()
        .map(|lease| LeaseKey {
            task_id: lease.task_id,
            token: lease.token.clone(),
        })
        .collect();
    let operation = async {
        for lease in leases {
            // Never start a prefetched file using an expired/cancelled lease.
            client
                .post::<_, bool>(
                    "/v1/heartbeat",
                    &LeaseKey {
                        task_id: lease.task_id,
                        token: lease.token.clone(),
                    },
                )
                .await?;
            if let Err(error) = handle_lease(config, client, lease, lease_ms).await {
                eprintln!("task {} interrupted: {error:#}", lease.task_id);
            }
        }
        Ok::<_, anyhow::Error>(())
    };
    tokio::pin!(operation);
    let mut interval = tokio::time::interval(Duration::from_millis((lease_ms / 3) as u64));
    interval.tick().await;
    loop {
        tokio::select! {
            result = &mut operation => return result,
            _ = interval.tick() => {
                // Completed members legitimately return false; the preflight check above
                // rejects lost ownership before any remaining file starts.
                tokio::time::timeout(Duration::from_millis((lease_ms / 3) as u64), client.post::<_, Vec<bool>>("/v1/filecopy/heartbeat", &keys)).await.context("partition heartbeat timed out")??;
            }
        }
    }
}

pub async fn worker(
    config: Config,
    client: Client,
    transfers: usize,
    idle_exit: Option<u64>,
) -> Result<()> {
    worker_with_id(
        config,
        client,
        transfers,
        idle_exit,
        format!("worker-{}", std::process::id()),
    )
    .await
}
async fn worker_slot(
    config: Config,
    client: Client,
    index: usize,
    desired: Arc<std::sync::atomic::AtomicUsize>,
    idle_exit: Option<u64>,
) -> Result<()> {
    use std::sync::atomic::Ordering;
    let mut idle_since = tokio::time::Instant::now();
    loop {
        if index >= desired.load(Ordering::SeqCst) {
            return Ok(());
        }
        let result = client.post::<_, Claimed>("/v1/claim", &()).await;
        match result {
            Ok(claimed) => {
                let mut leases: Vec<_> = claimed.lease.into_iter().collect();
                leases.extend(claimed.prefetched);
                if leases.is_empty() {
                    if idle_exit.is_some_and(|s| idle_since.elapsed().as_secs() >= s) {
                        return Ok(());
                    }
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    continue;
                }
                if index >= desired.load(Ordering::SeqCst) && client.live {
                    for lease in &leases {
                        client
                            .post::<_, bool>(
                                "/v1/release",
                                &LeaseKey {
                                    task_id: lease.task_id,
                                    token: lease.token.clone(),
                                },
                            )
                            .await?;
                    }
                    return Ok(());
                }
                let result = if client.file_jobs && leases[0].task.transfer.file_jobs.is_some() {
                    handle_partition(&config, &client, &leases, claimed.lease_ms).await
                } else {
                    handle_lease(&config, &client, &leases[0], claimed.lease_ms).await
                };
                if let Err(error) = result {
                    eprintln!("worker slot {index}: {error:#}");
                }
                idle_since = tokio::time::Instant::now();
            }
            Err(error) => {
                eprintln!("claim failed: {error:#}");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}
pub async fn worker_with_id(
    config: Config,
    client: Client,
    transfers: usize,
    idle_exit: Option<u64>,
    id: String,
) -> Result<()> {
    tokio::select! {result=worker_body(config,client,transfers,idle_exit,id,None)=>result,_=crate::daemon::parent_gone()=>{eprintln!("worker supervisor exited");Ok(())}}
}
pub(crate) async fn worker_body(
    mut config: Config,
    mut client: Client,
    transfers: usize,
    idle_exit: Option<u64>,
    id: String,
    local_ready: Option<tokio::sync::oneshot::Sender<()>>,
) -> Result<()> {
    use std::{
        collections::BTreeSet,
        sync::atomic::{AtomicUsize, Ordering},
    };
    ensure!(
        (1..=256).contains(&transfers),
        "transfers must be in 1..=256"
    );
    ensure!(!id.is_empty() && id.len() <= 256, "invalid worker id");
    config.fingerprint()?;
    client = client.negotiate_worker().await?;
    let (control, mut watch) =
        crate::live::Control::start(config.runtime_file.clone(), config.runtime.clone(), None)
            .await?;
    if !client.live {
        if let Some(watch) = watch.take() {
            watch.abort();
        }
        ensure!(
            control.settings() == crate::live::Settings::default(),
            "upgrade master to use live concurrency controls"
        );
        if control.configured {
            eprintln!("legacy master: runtime reload disabled; using startup transfers");
        }
    }
    let mut remote = if client.live {
        Some(client.runtime(&id).await?)
    } else {
        None
    };
    client.unbatched = control.configured || remote.as_ref().is_some_and(|r| r.configured);
    config.governor = Default::default();
    let effective = |remote: &Option<RuntimeReply>| {
        let local = control.settings();
        let ceiling = remote
            .as_ref()
            .and_then(|r| r.worker_override)
            .or(local.worker(&id))
            .or(local.worker_transfers)
            .or_else(|| remote.as_ref().and_then(|r| r.worker_transfers))
            .unwrap_or(transfers);
        config.governor.configure(
            local.adaptive.or_else(|| remote.as_ref()?.adaptive.clone()),
            ceiling,
        )
    };
    let desired = Arc::new(AtomicUsize::new(effective(&remote)));
    let mut active = BTreeSet::new();
    let mut idled = BTreeSet::new();
    let mut set = tokio::task::JoinSet::new();
    if let Some(ready) = local_ready {
        ready
            .send(())
            .map_err(|_| anyhow::anyhow!("local coordinator stopped"))?;
    } else {
        crate::daemon::ready()?;
    }
    let mut tick = tokio::time::interval(Duration::from_millis(500));
    tick.tick().await;
    let mut last_error = String::new();
    let shutdown = crate::live::shutdown_signal();
    tokio::pin!(shutdown);
    loop {
        let target = desired.load(Ordering::SeqCst);
        for index in 0..target {
            if !active.contains(&index) && !idled.contains(&index) {
                active.insert(index);
                let cfg = config.clone();
                let api = client.clone();
                let limit = desired.clone();
                set.spawn(
                    async move { (index, worker_slot(cfg, api, index, limit, idle_exit).await) },
                );
            }
        }
        if target > 0 && active.is_empty() && idle_exit.is_some() {
            break;
        }
        tokio::select! {
                    _=&mut shutdown=>{desired.store(0,Ordering::SeqCst);break;}
                    item=set.join_next(),if !active.is_empty()=>{if let Some(item)=item {let(index,result)=item?;active.remove(&index);if let Err(error)=result{eprintln!("worker slot stopped: {error:#}");}
        if index<desired.load(Ordering::SeqCst){idled.insert(index);}}}
                    _=tick.tick()=>{
                        if client.live {
                            match tokio::time::timeout(Duration::from_secs(2),client.runtime(&id)).await {
                                Ok(Ok(next))=>{remote=Some(next);last_error.clear();}
                                error=>{let text=format!("runtime poll failed: {error:?}");if text!=last_error{eprintln!("{text}; retaining limits");last_error=text;}}
                            }
                        }
                        let next=effective(&remote);
                        if next!=desired.load(Ordering::SeqCst){eprintln!("worker {id} concurrency -> {next}");desired.store(next,Ordering::SeqCst);idled.clear();}
                    }
                }
    }
    desired.store(0, Ordering::SeqCst);
    if tokio::time::timeout(Duration::from_secs(30), async {
        while set.join_next().await.is_some() {}
    })
    .await
    .is_err()
    {
        set.abort_all();
        while set.join_next().await.is_some() {}
    }
    if let Some(watch) = watch {
        watch.abort();
    }
    Ok(())
}
