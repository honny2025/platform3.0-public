//! 网关转发路由（§7 最简网关）。与 Python api/routes_gateway.py 对齐。
//!
//! `/gateway/{service_id}/{path}` → `http://{node.ip}:{service.port}/{path}`，
//! 透传方法/头/体/查询参数；每转一次记耗时与计数（见 services::gateway）。

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Path as AxPath, RawQuery, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::Response;
use axum::routing::{get, MethodRouter};
use axum::{Json, Router};
use serde_json::Value;
use base64::{engine::general_purpose::STANDARD as BASE64, Engine};

use crate::api::auth::SharedAuth;
use crate::api::helpers;
use crate::error::{ApiError, ApiResult};
use crate::state::AppState;

type SharedState = Arc<AppState>;
const GATEWAY_BODY_LIMIT: usize = 1024 * 1024;

pub fn router() -> Router<SharedState> {
    Router::new()
        .route("/gateway/{service_id}/stats", get(gateway_stats))
        .route("/gateway/{service_id}", forward_router(forward_root))
        .route("/gateway/{service_id}/{*path}", forward_router(forward_path))
        .layer(DefaultBodyLimit::max(GATEWAY_BODY_LIMIT))
}

/// 只透传 Python 版支持的方法（GET/POST/PUT/DELETE/PATCH/OPTIONS/HEAD）。
fn forward_router<H, T>(handler: H) -> MethodRouter<SharedState>
where
    H: axum::handler::Handler<T, SharedState> + Clone,
    T: Send + Sync + 'static,
{
    get(handler.clone())
        .post(handler.clone())
        .put(handler.clone())
        .delete(handler.clone())
        .patch(handler.clone())
        .options(handler.clone())
        .head(handler)
}

async fn gateway_stats(
    _auth: SharedAuth,
    State(state): State<SharedState>,
    AxPath(service_id): AxPath<String>,
) -> ApiResult<Json<Value>> {
    let conn = state
        .pool
        .get()
        .map_err(|e| ApiError::internal(format!("数据库连接失败：{e}")))?;
    if helpers::read_service(&conn, &service_id).is_none() {
        return Err(ApiError::not_found("service not found"));
    }
    Ok(Json(state.gateway.get(&service_id)))
}

async fn forward_root(
    _auth: SharedAuth,
    State(state): State<SharedState>,
    AxPath(service_id): AxPath<String>,
    method: Method,
    headers: HeaderMap,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> ApiResult<Response> {
    do_forward(&state, &service_id, "", method, headers, body, query).await
}

async fn forward_path(
    _auth: SharedAuth,
    State(state): State<SharedState>,
    AxPath((service_id, path)): AxPath<(String, String)>,
    method: Method,
    headers: HeaderMap,
    RawQuery(query): RawQuery,
    body: Bytes,
) -> ApiResult<Response> {
    do_forward(&state, &service_id, &path, method, headers, body, query).await
}

fn is_hop_by_hop(name: &str) -> bool {
    matches!(
        name,
        "host" | "content-length" | "connection" | "transfer-encoding" | "expect" | "x-auth-token"
    )
}

fn strip_platform_token(query: Option<String>, platform_token: &str) -> Option<String> {
    let query = query?;
    let mut url = reqwest::Url::parse("http://localhost/").expect("static URL");
    url.set_query(Some(&query));
    let retained: Vec<(String, String)> = url.query_pairs()
        .filter(|(key, value)| key != "token" || value != platform_token)
        .map(|(key, value)| (key.into_owned(), value.into_owned()))
        .collect();
    url.set_query(None);
    if retained.is_empty() {
        None
    } else {
        url.query_pairs_mut().extend_pairs(retained);
        url.query().map(String::from)
    }
}

async fn do_forward(
    state: &SharedState,
    service_id: &str,
    path: &str,
    method: Method,
    headers: HeaderMap,
    body: Bytes,
    query: Option<String>,
) -> ApiResult<Response> {
    let conn = state
        .pool
        .get()
        .map_err(|e| ApiError::internal(format!("数据库连接失败：{e}")))?;
    let svc = helpers::read_service(&conn, service_id)
        .ok_or_else(|| ApiError::not_found("service not found"))?;

    let query = strip_platform_token(query, &state.config.server.token);
    let supports_tunnel = state.registry.get(&svc.node_id)
        .and_then(|node| node.get("capabilities").cloned())
        .and_then(|caps| caps.get("gateway_request").and_then(Value::as_bool))
        == Some(true);
    if supports_tunnel {
        if body.len() > GATEWAY_BODY_LIMIT {
            return Err(ApiError::bad_request("网关请求超过 1 MiB"));
        }
        let t0 = Instant::now();
        let result = forward_over_agent(state, &svc.node_id, svc.port, path, &method, &headers, &body, query).await;
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        match &result {
            Ok(response) => state.gateway.record(service_id, true, ms, Some(response.status().as_u16() as i64)),
            Err(_) => state.gateway.record(service_id, false, ms, None),
        }
        return result;
    }

    let node_ip = state
        .registry
        .get(&svc.node_id)
        .and_then(|v| v.get("ip").and_then(|i| i.as_str()).map(String::from))
        .filter(|s| !s.is_empty());
    if node_ip.is_none() || svc.port == 0 {
        return Err(ApiError::bad_request(
            "服务缺少可达地址（节点 IP 或端口为空），无法转发",
        ));
    }

    let mut url = format!("http://{}:{}/{}", node_ip.unwrap(), svc.port, path.trim_start_matches('/'));
    if let Some(q) = query {
        if !q.is_empty() {
            url = format!("{url}?{q}");
        }
    }

    let req_method = reqwest::Method::from_bytes(method.as_str().as_bytes())
        .map_err(|e| ApiError::bad_request(format!("不支持的方法：{e}")))?;

    let mut rh = reqwest::header::HeaderMap::new();
    for (name, value) in headers.iter() {
        let lower = name.as_str().to_ascii_lowercase();
        if is_hop_by_hop(&lower) {
            continue;
        }
        if let (Ok(n), Ok(v)) = (
            reqwest::header::HeaderName::from_bytes(name.as_str().as_bytes()),
            reqwest::header::HeaderValue::from_bytes(value.as_bytes()),
        ) {
            rh.insert(n, v);
        }
    }

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .map_err(|e| ApiError::internal(format!("构造网关客户端失败：{e}")))?;

    let t0 = Instant::now();
    match client.request(req_method, url.as_str()).headers(rh).body(body).send().await {
        Ok(resp) => {
            let status = resp.status().as_u16();
            let resp_headers = resp.headers().clone();
            let bytes = resp
                .bytes()
                .await
                .map_err(|e| ApiError::internal(format!("读取转发响应失败：{e}")))?;
            let ms = t0.elapsed().as_secs_f64() * 1000.0;

            let mut builder = Response::builder().status(StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY));
            for (name, value) in resp_headers.iter() {
                let lower = name.as_str().to_ascii_lowercase();
                if is_hop_by_hop(&lower) {
                    continue;
                }
                builder = builder.header(name.clone(), value.clone());
            }
            let response = builder
                .body(Body::from(bytes))
                .map_err(|e| ApiError::internal(format!("构造转发响应失败：{e}")))?;

            state.gateway.record(service_id, true, ms, Some(status as i64));
            Ok(response)
        }
        Err(e) => {
            let ms = t0.elapsed().as_secs_f64() * 1000.0;
            state.gateway.record(service_id, false, ms, None);
            Err(ApiError::bad_gateway(format!("网关转发失败：{e}")))
        }
    }
}

async fn forward_over_agent(
    state: &SharedState,
    node_id: &str,
    port: i64,
    path: &str,
    method: &Method,
    headers: &HeaderMap,
    body: &Bytes,
    query: Option<String>,
) -> ApiResult<Response> {
    if port <= 0 || port > u16::MAX as i64 {
        return Err(ApiError::bad_request("服务端口无效"));
    }
    let mut request_headers = serde_json::Map::new();
    for (name, value) in headers {
        if !is_hop_by_hop(name.as_str()) {
            if let Ok(value) = value.to_str() {
                request_headers.insert(name.to_string(), serde_json::json!(value));
            }
        }
    }
    let payload = serde_json::json!({
        "port": port,
        "method": method.as_str(),
        "path": path,
        "query": query,
        "headers": request_headers,
        "body_b64": BASE64.encode(body),
    });
    let (delivered, _, ack) = state.manager
        .send_command_result(node_id, "gateway_request", payload, 12.0).await;
    if !delivered {
        return Err(ApiError::service_unavailable("节点不在线，网关无法转发"));
    }
    let ack = ack.ok_or_else(|| ApiError::gateway_timeout("设备网关回执超时"))?;
    if ack.get("ok").and_then(Value::as_bool) != Some(true) {
        let error = ack.get("error").and_then(Value::as_str).unwrap_or("设备网关请求失败");
        return Err(ApiError::bad_gateway(error));
    }
    let result = ack.get("result").ok_or_else(|| ApiError::bad_gateway("网关回执缺少结果"))?;
    let status = result.get("status_code").and_then(Value::as_u64)
        .and_then(|code| u16::try_from(code).ok())
        .and_then(|code| StatusCode::from_u16(code).ok())
        .ok_or_else(|| ApiError::bad_gateway("网关回执状态码无效"))?;
    let bytes = BASE64.decode(result.get("body_b64").and_then(Value::as_str).unwrap_or(""))
        .map_err(|_| ApiError::bad_gateway("网关回执内容无效"))?;
    if bytes.len() > GATEWAY_BODY_LIMIT {
        return Err(ApiError::bad_gateway("网关回执超过 1 MiB"));
    }
    let mut builder = Response::builder().status(status);
    if let Some(response_headers) = result.get("headers").and_then(Value::as_object) {
        for (name, value) in response_headers {
            if is_hop_by_hop(name) || matches!(name.as_str(), "content-encoding" | "content-length") {
                continue;
            }
            if let (Ok(name), Some(value)) = (
                axum::http::header::HeaderName::from_bytes(name.as_bytes()),
                value.as_str().and_then(|v| axum::http::header::HeaderValue::from_str(v).ok()),
            ) {
                builder = builder.header(name, value);
            }
        }
    }
    builder.body(Body::from(bytes))
        .map_err(|e| ApiError::internal(format!("构造网关响应失败：{e}")))
}

#[cfg(test)]
mod tests {
    use super::{is_hop_by_hop, strip_platform_token};

    #[test]
    fn gateway_does_not_forward_platform_credentials() {
        assert!(is_hop_by_hop("x-auth-token"));
        assert!(is_hop_by_hop("expect"));
        assert_eq!(
            strip_platform_token(Some("token=secret&item=one%20two".into()), "secret").as_deref(),
            Some("item=one+two")
        );
        assert_eq!(strip_platform_token(Some("token=secret".into()), "secret"), None);
        assert_eq!(
            strip_platform_token(Some("token=backend".into()), "secret").as_deref(),
            Some("token=backend")
        );
    }
}
