//! 共享 token 鉴权提取器，以及从请求里取令牌的小工具。
//!
//! 与 Python `core/security.py` 的 `require_token` 对齐：
//! - REST 共享 token 走 `X-Auth-Token` 头或 `?token=` 查询参数；
//! - 下载令牌 / 传输令牌是另外的信任域，由各路由自行读取（见 models / files）。

use axum::extract::FromRequestParts;
use axum::http::header::HeaderMap;
use axum::http::request::Parts;

use crate::error::ApiError;
use crate::security;

/// 按名字读请求头（大小写不敏感，axum 已统一小写存储）。
pub fn header_value(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// 从查询串里取 `token`（一次解析，URL 解码）。
pub fn query_token(query: Option<&str>) -> Option<String> {
    let q = query?;
    for pair in q.split('&') {
        if let Some((k, v)) = pair.split_once('=') {
            if k == "token" {
                let decoded = urlencoding::decode(v).unwrap_or_else(|_| v.into());
                let s = decoded.trim().to_string();
                if !s.is_empty() {
                    return Some(s);
                }
            }
        }
    }
    None
}

/// 从 REST 请求里取候选共享 token（头优先，其次查询串）。
pub fn candidate_token(headers: &HeaderMap, query: Option<&str>) -> Option<String> {
    header_value(headers, "x-auth-token").or_else(|| query_token(query))
}

/// 共享 token 鉴权提取器。作为 handler 参数即等于 FastAPI 的 `Depends(require_token)`。
/// 校验失败统一 401（与 Python 的报错文案一致）。
pub struct SharedAuth;

const COOKIE: &str = "__Host-platform_session";
const TTL: std::time::Duration = std::time::Duration::from_secs(3600);
type Sessions = std::collections::HashMap<String, std::time::Instant>;
static SESSIONS: std::sync::LazyLock<std::sync::Mutex<Sessions>> =
    std::sync::LazyLock::new(Default::default);

fn cookie_id(headers: &HeaderMap) -> Option<&str> {
    headers.get("cookie")?.to_str().ok()?.split(';').find_map(|pair| {
        let (name, value) = pair.trim().split_once('=')?;
        (name == COOKIE).then_some(value)
    })
}

pub fn browser_session(headers: &HeaderMap) -> bool {
    let Some(id) = cookie_id(headers) else { return false };
    SESSIONS.lock().unwrap().get(id).is_some_and(|t| t.elapsed() < TTL)
}

pub async fn login(headers: HeaderMap) -> Result<impl axum::response::IntoResponse, ApiError> {
    if !security::verify_token(header_value(&headers, "x-auth-token").as_deref()) {
        return Err(ApiError::unauthorized("无效的平台凭据"));
    }
    let id = format!("{}{}", uuid::Uuid::new_v4().simple(), uuid::Uuid::new_v4().simple());
    let mut sessions = SESSIONS.lock().unwrap();
    sessions.retain(|_, t| t.elapsed() < TTL);
    if sessions.len() >= 1024 { return Err(ApiError::unauthorized("会话已满")); }
    sessions.insert(id.clone(), std::time::Instant::now());
    Ok(([("set-cookie", format!("{COOKIE}={id}; Path=/; HttpOnly; Secure; SameSite=Strict")),
         ("cache-control", "no-store".into())], ""))
}

pub async fn logout(headers: HeaderMap) -> impl axum::response::IntoResponse {
    if let Some(id) = cookie_id(&headers) { SESSIONS.lock().unwrap().remove(id); }
    ([("set-cookie", "__Host-platform_session=; Path=/; HttpOnly; Secure; SameSite=Strict; Max-Age=0"), ("cache-control", "no-store")], "")
}

impl<S> FromRequestParts<S> for SharedAuth
where
    S: Send + Sync,
{
    type Rejection = ApiError;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let token = header_value(&parts.headers, "x-auth-token");
        if security::verify_token(token.as_deref()) || browser_session(&parts.headers) {
            Ok(SharedAuth)
        } else {
            Err(ApiError::unauthorized("无效或缺失的 token（请检查 X-Auth-Token）"))
        }
    }
}
