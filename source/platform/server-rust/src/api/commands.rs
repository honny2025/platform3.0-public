//! Read-only command delivery and acknowledgement status.

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::routing::get;
use axum::{Json, Router};
use serde_json::{json, Value};

use crate::api::auth::SharedAuth;
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

type SharedState = Arc<AppState>;

pub fn router() -> Router<SharedState> {
    Router::new().route("/commands/{cmd_id}", get(get_command))
}

async fn get_command(
    _auth: SharedAuth,
    State(state): State<SharedState>,
    Path(cmd_id): Path<String>,
) -> ApiResult<Json<Value>> {
    let conn = state.pool.get()
        .map_err(|e| ApiError::internal(format!("数据库连接失败：{e}")))?;
    conn.execute(
        "UPDATE command_receipts SET status = 'unknown' \
         WHERE cmd_id = ?1 AND status IN ('queued', 'sent') AND expires_at <= ?2",
        rusqlite::params![cmd_id, crate::time::now().and_utc().timestamp_millis() as f64 / 1000.0],
    ).map_err(|e| ApiError::internal(format!("更新命令状态失败：{e}")))?;
    let row = conn.query_row(
        "SELECT node_id, command_type, status, created_at, expires_at, ack_at, error \
         FROM command_receipts WHERE cmd_id = ?1",
        [&cmd_id],
        |row| Ok(json!({
            "cmd_id": cmd_id,
            "node_id": row.get::<_, String>(0)?,
            "command_type": row.get::<_, String>(1)?,
            "status": row.get::<_, String>(2)?,
            "created_at": row.get::<_, f64>(3)?,
            "expires_at": row.get::<_, f64>(4)?,
            "ack_at": row.get::<_, Option<f64>>(5)?,
            "error": row.get::<_, String>(6)?,
        })),
    );
    match row {
        Ok(value) => Ok(Json(value)),
        Err(rusqlite::Error::QueryReturnedNoRows) => Err(ApiError::not_found("命令不存在")),
        Err(error) => Err(ApiError::internal(format!("读取命令状态失败：{error}"))),
    }
}
