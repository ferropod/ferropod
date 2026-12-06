use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    response::IntoResponse,
    Json,
};
use bytes::Bytes;
use serde::Deserialize;

use crate::core::model::{FerroError, OutboxEventInput, SqlValue, UserDbOpts};
use crate::core::service::PlatformService;
use crate::gateway::guard::ApiError;

use super::AuthCaller;

#[derive(Debug, Deserialize)]
pub(super) struct CreateDbReq {
    group: Option<String>,
    name: String,
    project_id: Option<String>,
    description: Option<String>,
    init_sql: Option<String>,
    max_rows: Option<usize>,
    max_size_mb: Option<usize>,
    foreign_keys: Option<bool>,
    read_only: Option<bool>,
    query_timeout_ms: Option<u64>,
    rate_limit_rpm: Option<u32>,
    journal_mode: Option<String>,
    cache_size_kb: Option<usize>,
    exclude_from_snapshot: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub(super) struct UpdateDbReq {
    group: Option<String>,
    description: Option<String>,
    max_rows: Option<usize>,
    max_size_mb: Option<usize>,
    foreign_keys: Option<bool>,
    read_only: Option<bool>,
    query_timeout_ms: Option<u64>,
    rate_limit_rpm: Option<u32>,
    journal_mode: Option<String>,
    cache_size_kb: Option<usize>,
    exclude_from_snapshot: Option<bool>,
}

#[derive(Debug, Deserialize)]
pub(super) struct DbQueryReq {
    sql: String,
    #[serde(default)]
    params: Vec<SqlValue>,
}

#[derive(Debug, Deserialize)]
pub(super) struct DbExecuteReq {
    statements: Vec<DbStatementItem>,
}

#[derive(Debug, Deserialize)]
pub(super) struct DbStatementItem {
    sql: String,
    #[serde(default)]
    params: Vec<SqlValue>,
}

pub(super) async fn db_list(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
) -> Result<impl IntoResponse, ApiError> {
    let items = svc.list_user_dbs(&caller).await.map_err(ApiError)?;
    Ok(Json(items))
}

pub(super) async fn db_create(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Json(req): Json<CreateDbReq>,
) -> Result<impl IntoResponse, ApiError> {
    let meta = svc
        .create_user_db_with_opts(
            &caller,
            &req.name,
            UserDbOpts {
                group: req.group,
                project_id: req.project_id,
                description: req.description,
                init_sql: req.init_sql,
                max_rows: req.max_rows,
                max_size_mb: req.max_size_mb,
                foreign_keys: req.foreign_keys,
                read_only: req.read_only,
                query_timeout_ms: req.query_timeout_ms,
                rate_limit_rpm: req.rate_limit_rpm,
                journal_mode: req.journal_mode,
                cache_size_kb: req.cache_size_kb,
                exclude_from_snapshot: req.exclude_from_snapshot,
            },
        )
        .await
        .map_err(ApiError)?;
    Ok((StatusCode::CREATED, Json(meta)))
}

pub(super) async fn db_update(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Path(id): Path<String>,
    Json(req): Json<UpdateDbReq>,
) -> Result<impl IntoResponse, ApiError> {
    let updated = svc
        .update_user_db(
            &caller,
            &id,
            UserDbOpts {
                group: req.group,
                project_id: None,
                description: req.description,
                init_sql: None,
                max_rows: req.max_rows,
                max_size_mb: req.max_size_mb,
                foreign_keys: req.foreign_keys,
                read_only: req.read_only,
                query_timeout_ms: req.query_timeout_ms,
                rate_limit_rpm: req.rate_limit_rpm,
                journal_mode: req.journal_mode,
                cache_size_kb: req.cache_size_kb,
                exclude_from_snapshot: req.exclude_from_snapshot,
            },
        )
        .await
        .map_err(ApiError)?;
    Ok(Json(updated))
}

pub(super) async fn db_delete(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    svc.delete_user_db(&caller, &id).await.map_err(ApiError)?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn db_schema(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let schema = svc.schema_user_db(&caller, &id).await.map_err(ApiError)?;
    Ok(Json(serde_json::json!({ "schema": schema })))
}

pub(super) async fn db_query(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Path(id): Path<String>,
    Json(req): Json<DbQueryReq>,
) -> Result<impl IntoResponse, ApiError> {
    let res = svc
        .query_user_db(&caller, &id, &req.sql, req.params)
        .await
        .map_err(ApiError)?;
    Ok(Json(res))
}

pub(super) async fn db_execute(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Path(id): Path<String>,
    Json(req): Json<DbExecuteReq>,
) -> Result<impl IntoResponse, ApiError> {
    let stmts = req
        .statements
        .into_iter()
        .map(|s| (s.sql, s.params))
        .collect();
    let affected = svc
        .execute_user_db_batch(&caller, &id, stmts)
        .await
        .map_err(ApiError)?;
    Ok(Json(serde_json::json!({ "rows_affected": affected })))
}

#[derive(Debug, Deserialize)]
pub(super) struct CreateDbFtsReq {
    name: String,
    table: String,
    columns: Vec<String>,
    tokenizer: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct DbFtsQueryReq {
    #[serde(default)]
    query: String,
}

pub(super) async fn db_fts_list(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Path(id): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let items = svc.list_user_db_fts(&caller, &id).await.map_err(ApiError)?;
    Ok(Json(items))
}

pub(super) async fn db_fts_create(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Path(id): Path<String>,
    Json(req): Json<CreateDbFtsReq>,
) -> Result<impl IntoResponse, ApiError> {
    let created = svc
        .create_user_db_fts(
            &caller,
            &id,
            &req.name,
            &req.table,
            req.columns,
            req.tokenizer.as_deref(),
        )
        .await
        .map_err(ApiError)?;
    Ok((StatusCode::CREATED, Json(created)))
}

pub(super) async fn db_fts_drop(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Path((id, name)): Path<(String, String)>,
) -> Result<impl IntoResponse, ApiError> {
    svc.drop_user_db_fts(&caller, &id, &name)
        .await
        .map_err(ApiError)?;
    Ok(StatusCode::NO_CONTENT)
}

pub(super) async fn db_fts_query(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Path((id, name)): Path<(String, String)>,
    Json(req): Json<DbFtsQueryReq>,
) -> Result<impl IntoResponse, ApiError> {
    let res = svc
        .query_user_db_fts(&caller, &id, &name, &req.query)
        .await
        .map_err(ApiError)?;
    Ok(Json(res))
}

#[derive(Debug, Deserialize)]
pub(super) struct DbOutboxExecuteReq {
    #[serde(default)]
    statements: Vec<DbStatementItem>,
    #[serde(default)]
    events: Vec<OutboxEventInput>,
}

#[derive(Debug, Deserialize)]
pub(super) struct DbOutboxListQuery {
    status: Option<String>,
    limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
pub(super) struct DbOutboxRelayReq {
    limit: Option<usize>,
}

pub(super) async fn db_outbox_execute(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Path(id): Path<String>,
    Json(req): Json<DbOutboxExecuteReq>,
) -> Result<impl IntoResponse, ApiError> {
    let stmts = req
        .statements
        .into_iter()
        .map(|s| (s.sql, s.params))
        .collect();
    let res = svc
        .execute_user_db_with_outbox(&caller, &id, stmts, req.events)
        .await
        .map_err(ApiError)?;
    Ok(Json(res))
}

pub(super) async fn db_outbox_list(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Path(id): Path<String>,
    Query(q): Query<DbOutboxListQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let items = svc
        .list_user_db_outbox(&caller, &id, q.status.as_deref(), q.limit.unwrap_or(100))
        .await
        .map_err(ApiError)?;
    Ok(Json(items))
}

pub(super) async fn db_outbox_relay(
    State(svc): State<PlatformService>,
    AuthCaller(caller): AuthCaller,
    Path(id): Path<String>,
    body: Bytes,
) -> Result<impl IntoResponse, ApiError> {
    let limit = if body.is_empty() {
        100
    } else {
        let req: DbOutboxRelayReq = serde_json::from_slice(&body)
            .map_err(|e| ApiError(FerroError::InvalidArgument(e.to_string())))?;
        req.limit.unwrap_or(100)
    };
    let res = svc
        .relay_user_db_outbox(&caller, &id, limit)
        .await
        .map_err(ApiError)?;
    Ok(Json(res))
}
