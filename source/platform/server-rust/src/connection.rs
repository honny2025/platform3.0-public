//! 连接管理器：node_id → Transport 映射，向 Agent 下发指令。
//!
//! 指令幂等（M5）：每条指令带全局唯一 cmd_id，Agent 侧去重。

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket};
use futures::stream::SplitSink;
use futures::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::sync::{oneshot, Mutex};

use crate::db::DbPool;

type WsSink = SplitSink<WebSocket, Message>;
const COMMAND_TTL_SECS: f64 = 60.0;

/// MVP 传输实现：Agent 主动拨出的 WebSocket（平台永不主动连手机）。
#[allow(dead_code)] // node_id/ip 为标识字段，访问器留作后续调试用
pub struct LocalWsTransport {
    node_id: String,
    ip: String,
    alive: Arc<AtomicBool>,
    sender: Arc<Mutex<WsSink>>,
}

#[allow(dead_code)] // new/node_id/ip 与 Python 版 transport 接口对齐，当前走 from_sink
impl LocalWsTransport {
    pub fn new(node_id: String, ws: WebSocket, ip: String) -> Self {
        let (sink, _stream) = ws.split();
        Self {
            node_id,
            ip,
            alive: Arc::new(AtomicBool::new(true)),
            sender: Arc::new(Mutex::new(sink)),
        }
    }

    /// 从已拆分的 sink 构造。WS handler 需要同时持有 stream 来读入站消息，
    /// 因此由 handler 先 `split()`，再把 sink 交给这里、stream 留着自己消费。
    pub fn from_sink(node_id: String, sink: WsSink, ip: String) -> Self {
        Self {
            node_id,
            ip,
            alive: Arc::new(AtomicBool::new(true)),
            sender: Arc::new(Mutex::new(sink)),
        }
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    pub fn ip(&self) -> &str {
        &self.ip
    }

    pub fn is_alive(&self) -> bool {
        self.alive.load(Ordering::SeqCst)
    }

    pub fn mark_dead(&self) {
        self.alive.store(false, Ordering::SeqCst);
    }

    /// 发送一条 JSON 消息。失败返回 false（绝不 panic）。
    pub async fn send(&self, payload: &Value) -> bool {
        if !self.is_alive() {
            return false;
        }
        let text = payload.to_string();
        let mut sink = self.sender.lock().await;
        match sink.send(Message::Text(text.into())).await {
            Ok(()) => true,
            Err(_) => {
                self.mark_dead();
                false
            }
        }
    }

    /// 主动关闭。
    pub async fn close(&self) {
        self.mark_dead();
        let mut sink = self.sender.lock().await;
        let _ = sink.send(Message::Close(None)).await;
    }
}

pub struct ConnectionManager {
    pool: DbPool,
    transports: Mutex<HashMap<String, Arc<LocalWsTransport>>>,
    pending: Mutex<HashMap<String, (String, oneshot::Sender<Value>)>>,
}

impl ConnectionManager {
    pub fn new(pool: DbPool) -> Arc<Self> {
        Arc::new(Self {
            pool,
            transports: Mutex::new(HashMap::new()),
            pending: Mutex::new(HashMap::new()),
        })
    }

    /// 注册（或替换）一条节点连接。旧连接会被主动关闭。
    pub async fn register(&self, node_id: &str, transport: Arc<LocalWsTransport>) {
        let old = {
            let mut map = self.transports.lock().await;
            map.insert(node_id.to_string(), transport)
        };
        if let Some(old) = old {
            old.close().await;
        }
    }

    /// 注销连接。只在当前登记的正是这条 transport 时才移除。
    pub async fn unregister(&self, node_id: &str, transport: Option<&Arc<LocalWsTransport>>) {
        let removed = {
            let mut map = self.transports.lock().await;
            match transport {
                Some(t) if map.get(node_id).map(|cur| !Arc::ptr_eq(cur, t)).unwrap_or(true) => None,
                _ => map.remove(node_id),
            }
        };
        if let Some(t) = removed {
            t.close().await;
        }
    }

    /// 取节点当前 transport（若仍存活）。
    pub async fn get(&self, node_id: &str) -> Option<Arc<LocalWsTransport>> {
        let map = self.transports.lock().await;
        match map.get(node_id) {
            Some(t) if t.is_alive() => Some(t.clone()),
            _ => None,
        }
    }

    #[allow(dead_code)] // 与 Python 版对齐，当前内部以 online_node_ids 为准
    pub async fn is_connected(&self, node_id: &str) -> bool {
        self.get(node_id).await.is_some()
    }

    /// 当前持有活跃连接的节点。
    pub async fn online_node_ids(&self) -> Vec<String> {
        let map = self.transports.lock().await;
        map.iter()
            .filter(|(_, t)| t.is_alive())
            .map(|(k, _)| k.clone())
            .collect()
    }

    #[allow(dead_code)] // 与 Python 版对齐
    pub async fn connected_nodes(&self) -> Vec<String> {
        self.online_node_ids().await
    }

    pub async fn count(&self) -> usize {
        self.online_node_ids().await.len()
    }

    /// 向单个节点发消息。节点不在线返回 false。
    pub async fn send(&self, node_id: &str, payload: &Value) -> bool {
        match self.get(node_id).await {
            Some(t) => t.send(payload).await,
            None => false,
        }
    }

    /// 下发一条带 cmd_id 的指令。返回 (是否送达, cmd_id)。
    /// `wait > 0` 时等待 ack/结果，超时不算失败。
    pub async fn send_command(
        &self,
        node_id: &str,
        cmd_type: &str,
        payload: Value,
        wait: f64,
    ) -> (bool, String) {
        let cmd_id = crate::util::new_cmd_id();
        let ts = epoch_secs();
        let message = serde_json::json!({
            "type": cmd_type,
            "cmd_id": cmd_id,
            "node_id": node_id,
            "ts": ts,
            "expires_at": ts + wait.max(COMMAND_TTL_SECS),
            "payload": payload,
        });
        if !self.record_command(&cmd_id, node_id, cmd_type, ts, ts + wait.max(COMMAND_TTL_SECS)) {
            return (false, cmd_id);
        }
        let receiver = if wait > 0.0 {
            Some(self.register_pending(&cmd_id, node_id).await)
        } else {
            None
        };
        let ok = self.send(node_id, &message).await;
        if !ok {
            self.pending.lock().await.remove(&cmd_id);
            self.set_status(&cmd_id, "delivery_failed", None);
            return (false, cmd_id);
        }
        self.set_status(&cmd_id, "sent", None);
        let Some(rx) = receiver else {
            return (true, cmd_id);
        };
        if !matches!(tokio::time::timeout(Duration::from_secs_f64(wait), rx).await, Ok(Ok(_))) {
            self.set_status(&cmd_id, "unknown", None);
        }
        {
            let mut pending = self.pending.lock().await;
            pending.remove(&cmd_id);
        }
        (true, cmd_id)
    }

    /// 下发指令并取回回执内容。返回 (是否送达, cmd_id, 回执或 None)。
    pub async fn send_command_result(
        &self,
        node_id: &str,
        cmd_type: &str,
        payload: Value,
        wait: f64,
    ) -> (bool, String, Option<Value>) {
        let cmd_id = crate::util::new_cmd_id();
        let ts = epoch_secs();
        let message = serde_json::json!({
            "type": cmd_type,
            "cmd_id": cmd_id,
            "node_id": node_id,
            "ts": ts,
            "expires_at": ts + wait.max(COMMAND_TTL_SECS),
            "payload": payload,
        });
        if !self.record_command(&cmd_id, node_id, cmd_type, ts, ts + wait.max(COMMAND_TTL_SECS)) {
            return (false, cmd_id, None);
        }
        let rx = self.register_pending(&cmd_id, node_id).await;
        let ok = self.send(node_id, &message).await;
        if !ok {
            self.pending.lock().await.remove(&cmd_id);
            self.set_status(&cmd_id, "delivery_failed", None);
            return (false, cmd_id, None);
        }
        self.set_status(&cmd_id, "sent", None);
        let result = match tokio::time::timeout(Duration::from_secs_f64(wait), rx).await {
            Ok(Ok(v)) => Some(v),
            _ => {
                self.set_status(&cmd_id, "unknown", None);
                None
            }
        };
        {
            let mut pending = self.pending.lock().await;
            pending.remove(&cmd_id);
        }
        (true, cmd_id, result)
    }

    async fn register_pending(&self, cmd_id: &str, node_id: &str) -> oneshot::Receiver<Value> {
        let (tx, rx) = oneshot::channel();
        self.pending.lock().await.insert(cmd_id.to_string(), (node_id.to_string(), tx));
        rx
    }

    fn record_command(&self, cmd_id: &str, node_id: &str, command_type: &str, ts: f64, expires_at: f64) -> bool {
        let result = self.pool.get().map_err(|e| e.to_string()).and_then(|conn| {
            conn.execute(
                "INSERT INTO command_receipts (cmd_id, node_id, command_type, status, created_at, expires_at) \
                 VALUES (?1, ?2, ?3, 'queued', ?4, ?5)",
                rusqlite::params![cmd_id, node_id, command_type, ts, expires_at],
            ).map(|_| ()).map_err(|e| e.to_string())
        });
        if let Err(error) = result {
            eprintln!("无法记录命令 {cmd_id}：{error}");
            return false;
        }
        true
    }

    fn set_status(&self, cmd_id: &str, status: &str, error: Option<&str>) {
        let result = self.pool.get().map_err(|e| e.to_string()).and_then(|conn| {
            conn.execute(
                "UPDATE command_receipts SET status = ?2, \
                 ack_at = CASE WHEN ?2 IN ('acknowledged', 'failed') THEN ?3 ELSE ack_at END, \
                 error = ?4 \
                 WHERE cmd_id = ?1 AND status IN ('queued', 'sent', 'unknown')",
                rusqlite::params![cmd_id, status, epoch_secs(), error.unwrap_or("").chars().take(200).collect::<String>()],
            ).map(|_| ()).map_err(|e| e.to_string())
        });
        if let Err(error) = result {
            eprintln!("无法更新命令 {cmd_id} 状态：{error}");
        }
    }

    /// 问一次 Agent 当前托管服务状态，返回 {service_id: {...}}。
    /// 返回 None 表示"没问到"（离线 / 超时 / Agent 不回），与空 map 严格区分。
    pub async fn fetch_service_states(&self, node_id: &str) -> Option<std::collections::HashMap<String, Value>> {
        let (_delivered, _cmd_id, result) = self
            .send_command_result(node_id, "list_services", serde_json::json!({}), 6.0)
            .await;
        let result = result?;
        if result.get("ok").and_then(|v| v.as_bool()) != Some(true) {
            return None;
        }
        let mut items = result.get("services").cloned();
        if items.is_none() {
            items = result.get("result").cloned();
        }
        if let Some(Value::Object(o)) = &items {
            if let Some(inner) = o.get("services") {
                items = Some(inner.clone());
            }
        }
        let arr = items?.as_array()?.clone();
        let mut out = std::collections::HashMap::new();
        for it in arr {
            if let Some(id) = it.get("service_id").and_then(|v| v.as_str()) {
                out.insert(id.to_string(), it);
            }
        }
        Some(out)
    }

    /// Agent 回执到达时兑现对应等待。
    pub async fn resolve_pending(&self, node_id: &str, cmd_id: &str, result: Value) {
        let belongs_to_node = self.pool.get().ok()
            .and_then(|conn| conn.query_row(
                "SELECT node_id FROM command_receipts WHERE cmd_id = ?1",
                [cmd_id],
                |row| row.get::<_, String>(0),
            ).ok())
            .is_some_and(|target| target == node_id);
        if !belongs_to_node {
            return;
        }
        let status = if result.get("ok").and_then(Value::as_bool) == Some(true) {
            "acknowledged"
        } else {
            "failed"
        };
        self.set_status(cmd_id, status, if status == "failed" { Some("agent_rejected") } else { None });
        let tx = {
            let mut pending = self.pending.lock().await;
            if pending.get(cmd_id).is_some_and(|(target, _)| target == node_id) {
                pending.remove(cmd_id).map(|(_, tx)| tx)
            } else {
                None
            }
        };
        if let Some(tx) = tx {
            let _ = tx.send(result);
        }
    }

    /// 关闭全部连接（进程退出时）。
    pub async fn close_all(&self) {
        let all: Vec<Arc<LocalWsTransport>> = {
            let map = self.transports.lock().await;
            map.values().cloned().collect()
        };
        for t in all {
            t.close().await;
        }
    }
}

fn epoch_secs() -> f64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

#[cfg(test)]
mod tests {
    use super::ConnectionManager;
    use serde_json::json;

    fn manager() -> std::sync::Arc<ConnectionManager> {
        let pool = r2d2::Pool::builder().max_size(1)
            .build(r2d2_sqlite::SqliteConnectionManager::memory()).unwrap();
        crate::db::init_db(&pool.get().unwrap()).unwrap();
        ConnectionManager::new(pool)
    }

    fn status(manager: &ConnectionManager, cmd_id: &str) -> String {
        manager.pool.get().unwrap().query_row(
            "SELECT status FROM command_receipts WHERE cmd_id = ?1",
            [cmd_id],
            |row| row.get(0),
        ).unwrap()
    }

    #[tokio::test]
    async fn immediate_ack_is_received_after_registration() {
        let manager = manager();
        assert!(manager.record_command("cmd-1", "device-1", "list_services", 1.0, 61.0));
        let rx = manager.register_pending("cmd-1", "device-1").await;
        manager.resolve_pending("device-1", "cmd-1", json!({"ok": true})).await;
        assert_eq!(rx.await.unwrap(), json!({"ok": true}));
        assert!(manager.pending.lock().await.is_empty());
        manager.set_status("cmd-1", "sent", None);
        assert_eq!(status(&manager, "cmd-1"), "acknowledged");
    }

    #[tokio::test]
    async fn wrong_device_cannot_resolve_command_ack() {
        let manager = manager();
        assert!(manager.record_command("cmd-1", "device-1", "list_services", 1.0, 61.0));
        let rx = manager.register_pending("cmd-1", "device-1").await;
        manager.resolve_pending("device-2", "cmd-1", json!({"ok": false})).await;
        assert!(manager.pending.lock().await.contains_key("cmd-1"));
        assert_eq!(status(&manager, "cmd-1"), "queued");
        manager.resolve_pending("device-1", "cmd-1", json!({"ok": true})).await;
        assert_eq!(rx.await.unwrap(), json!({"ok": true}));
        assert_eq!(status(&manager, "cmd-1"), "acknowledged");
    }

    #[tokio::test]
    async fn late_ack_resolves_unknown_without_storing_payload() {
        let manager = manager();
        assert!(manager.record_command("cmd-2", "device-1", "gateway_request", 1.0, 61.0));
        manager.set_status("cmd-2", "sent", None);
        manager.set_status("cmd-2", "unknown", None);
        manager.resolve_pending("device-1", "cmd-2", json!({"ok": false, "error": "failed", "body_b64": "private"})).await;
        assert_eq!(status(&manager, "cmd-2"), "failed");
        let detail: String = manager.pool.get().unwrap().query_row(
            "SELECT error FROM command_receipts WHERE cmd_id = 'cmd-2'",
            [],
            |row| row.get(0),
        ).unwrap();
        assert_eq!(detail, "agent_rejected");
    }

    #[test]
    fn restart_marks_unresolved_commands_unknown() {
        let manager = manager();
        assert!(manager.record_command("queued", "device-1", "list_services", 1.0, 61.0));
        assert!(manager.record_command("sent", "device-1", "list_services", 1.0, 61.0));
        assert!(manager.record_command("done", "device-1", "list_services", 1.0, 61.0));
        manager.set_status("sent", "sent", None);
        manager.set_status("done", "acknowledged", None);
        crate::db::init_db(&manager.pool.get().unwrap()).unwrap();
        assert_eq!(status(&manager, "queued"), "unknown");
        assert_eq!(status(&manager, "sent"), "unknown");
        assert_eq!(status(&manager, "done"), "acknowledged");
    }
}
