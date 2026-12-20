//! 节点接口。与 Python api/routes_nodes.py 对齐。
//!
//! 快照（NodeOut）统一由 `NodeRegistry` 产出，这里不再手写字段列表 ——
//! 参见 schemas/__init__.py NodeOut 与 node_registry::NodeRow::snapshot。

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::routing::get;
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::api::auth::SharedAuth;
use crate::api::helpers;
use crate::error::{ApiError, ApiResult};
use crate::services::metrics_query;
use crate::state::AppState;
use crate::time;

type SharedState = Arc<AppState>;

pub fn router() -> Router<SharedState> {
    Router::new()
        .route("/nodes", get(list_nodes))
        .route("/nodes/enrollment", axum::routing::post(issue))
        .route("/nodes/enrollment/redeem", axum::routing::post(redeem))
        .route("/nodes/{node_id}", get(get_node).patch(update_node).delete(delete_node))
        .route("/nodes/{node_id}/metrics", get(node_metrics))
        .route("/nodes/{node_id}/metrics/latest", get(node_metrics_latest))
        .route("/nodes/{node_id}/services", get(node_services))
}

#[derive(Deserialize)]
struct Enrollment { node_id: String }

#[derive(Deserialize)]
struct Redemption { node_id: String, code: String }

fn secret() -> String { format!("{}{}", uuid::Uuid::new_v4().simple(), uuid::Uuid::new_v4().simple()) }
fn digest(s: &str) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(s.as_bytes()))
}
fn db_err(_: rusqlite::Error) -> ApiError { ApiError::internal("节点准入存储异常") }

async fn issue(_auth: SharedAuth, State(state): State<SharedState>, Json(req): Json<Enrollment>) -> ApiResult<impl axum::response::IntoResponse> {
    let id = req.node_id.trim();
    if id.is_empty() || id.len()>64 || !id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_') {
        return Err(ApiError::bad_request("节点 ID 需为 1–64 位字母、数字、横线或下划线"));
    }
    let mut conn = state.pool.get().map_err(|_| ApiError::service_unavailable("数据库不可用"))?;
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(db_err)?;
    let created = tx.execute("INSERT INTO nodes(node_id,name,created_at,updated_at) VALUES(?1,?1,?2,?2) ON CONFLICT(node_id) DO NOTHING",rusqlite::params![id,time::now_db()]).map_err(db_err)?;
    if created == 0 && !tx.query_row("SELECT EXISTS(SELECT 1 FROM node_enrollments JOIN nodes USING(node_id) WHERE node_id=? AND device_token='')",[id],|r|r.get::<_,bool>(0)).map_err(db_err)? { return Err(ApiError::conflict("节点已存在，不能重新签发准入码")); }
    let code = secret();
    tx.execute("INSERT OR REPLACE INTO node_enrollments VALUES(?1,?2,unixepoch()+900)",rusqlite::params![id,digest(&code)]).map_err(db_err)?;
    tx.commit().map_err(db_err)?;
    Ok(([("cache-control","no-store")], Json(json!({"node_id":id,"code":code,"expires_in":900}))))
}

async fn redeem(State(state): State<SharedState>, Json(req): Json<Redemption>) -> ApiResult<impl axum::response::IntoResponse> {
    let mut conn = state.pool.get().map_err(|_| ApiError::service_unavailable("数据库不可用"))?;
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).map_err(db_err)?;
    let consumed=tx.execute("DELETE FROM node_enrollments WHERE node_id=?1 AND digest=?2 AND expires>unixepoch()",rusqlite::params![req.node_id,digest(&req.code)]).map_err(db_err)?;
    if consumed!=1 {return Err(ApiError::unauthorized("准入码无效或已过期"));}
    let token=secret();
    if tx.execute("UPDATE nodes SET device_token=?1,device_token_issued_at=?2 WHERE node_id=?3 AND device_token=''",rusqlite::params![token,time::now_db(),req.node_id]).map_err(db_err)?!=1 {return Err(ApiError::conflict("设备已注册"));}
    tx.commit().map_err(db_err)?;
    Ok(([("cache-control","no-store")], Json(json!({"device_token":token}))))
}

#[derive(Deserialize)]
struct ListQuery {
    status: Option<String>,
}

async fn list_nodes(
    _auth: SharedAuth,
    State(state): State<SharedState>,
    Query(q): Query<ListQuery>,
) -> Json<Value> {
    let items = state.registry.list(q.status.as_deref());
    let total = items.len();
    Json(json!({ "items": items, "total": total }))
}

async fn get_node(
    _auth: SharedAuth,
    State(state): State<SharedState>,
    Path(node_id): Path<String>,
) -> ApiResult<Json<Value>> {
    match state.registry.get(&node_id) {
        Some(item) => Ok(Json(item)),
        None => Err(ApiError::not_found(format!("节点不存在: {node_id}"))),
    }
}

#[derive(Deserialize)]
struct UpdateIn {
    name: String,
    #[serde(default)]
    note: Option<String>,
}

async fn update_node(
    _auth: SharedAuth,
    State(state): State<SharedState>,
    Path(node_id): Path<String>,
    Json(body): Json<UpdateIn>,
) -> ApiResult<Json<Value>> {
    let name = body.name.trim();
    if name.is_empty() || name.chars().count() > 128 {
        return Err(ApiError::bad_request("name 长度需在 1..128 之间"));
    }
    let conn = state
        .pool
        .get()
        .map_err(|e| ApiError::internal(format!("数据库连接失败：{e}")))?;
    let affected = conn
        .execute(
            "UPDATE nodes SET name = ?2, note = COALESCE(?3, note), updated_at = ?4 WHERE node_id = ?1",
            rusqlite::params![node_id, name, body.note, time::now_db()],
        )
        .map_err(|e| ApiError::internal(format!("更新节点失败：{e}")))?;
    if affected == 0 {
        return Err(ApiError::not_found(format!("节点不存在: {node_id}")));
    }
    drop(conn);
    match state.registry.get(&node_id) {
        Some(item) => Ok(Json(item)),
        None => Err(ApiError::not_found(format!("节点不存在: {node_id}"))),
    }
}

async fn delete_node(
    _auth: SharedAuth,
    State(state): State<SharedState>,
    Path(node_id): Path<String>,
) -> ApiResult<Json<Value>> {
    if !state.registry.delete(&node_id) {
        return Err(ApiError::not_found(format!("节点不存在: {node_id}")));
    }
    Ok(Json(json!({ "ok": true, "node_id": node_id })))
}

#[derive(Deserialize)]
struct MetricsQuery {
    #[serde(default = "default_minutes")]
    minutes: i64,
    #[serde(default = "default_limit")]
    limit: i64,
}
fn default_minutes() -> i64 {
    30
}
fn default_limit() -> i64 {
    500
}

async fn node_metrics(
    _auth: SharedAuth,
    State(state): State<SharedState>,
    Path(node_id): Path<String>,
    Query(q): Query<MetricsQuery>,
) -> ApiResult<Json<Value>> {
    let minutes = q.minutes.clamp(1, 60 * 24 * 365);
    let limit = q.limit.clamp(1, 5000) as usize;
    if state.registry.get(&node_id).is_none() {
        return Err(ApiError::not_found(format!("节点不存在: {node_id}")));
    }
    let since = time::now() - chrono::Duration::minutes(minutes);
    let until = time::now();
    let conn = state
        .pool
        .get()
        .map_err(|e| ApiError::internal(format!("数据库连接失败：{e}")))?;
    let (rows, plan) = metrics_query::fetch_history(&conn, &[node_id.clone()], since, until);
    let picked: Vec<&crate::services::metrics_query::MetricRow> = if rows.len() > limit {
        rows[rows.len() - limit..].iter().map(|(r, _)| r).collect()
    } else {
        rows.iter().map(|(r, _)| r).collect()
    };
    let items: Vec<Value> = picked.iter().map(|r| r.api_json()).collect();
    let tiers: Vec<String> = plan.iter().map(|(t, _, _)| t.clone()).collect();
    Ok(Json(json!({
        "node_id": node_id,
        "count": items.len(),
        "items": items,
        "tiers": tiers,
    })))
}

async fn node_metrics_latest(
    _auth: SharedAuth,
    State(state): State<SharedState>,
    Path(node_id): Path<String>,
) -> ApiResult<Json<Value>> {
    if state.registry.get(&node_id).is_none() {
        return Err(ApiError::not_found(format!("节点不存在: {node_id}")));
    }
    let conn = state
        .pool
        .get()
        .map_err(|e| ApiError::internal(format!("数据库连接失败：{e}")))?;
    let samples = metrics_query::latest_samples(&conn, Some(&[node_id.clone()]));
    match samples.get(&node_id) {
        Some(row) => Ok(Json(row.api_json())),
        None => Ok(Json(Value::Null)),
    }
}

async fn node_services(
    _auth: SharedAuth,
    State(state): State<SharedState>,
    Path(node_id): Path<String>,
) -> ApiResult<Json<Value>> {
    if state.registry.get(&node_id).is_none() {
        return Err(ApiError::not_found(format!("节点不存在: {node_id}")));
    }
    let conn = state
        .pool
        .get()
        .map_err(|e| ApiError::internal(format!("数据库连接失败：{e}")))?;
    let items = helpers::list_service_summaries(&conn, &node_id);
    let total = items.len();
    Ok(Json(json!({ "items": items, "total": total })))
}
