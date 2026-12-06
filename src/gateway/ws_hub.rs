use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use chrono::Utc;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::core::model::{FerroError, Result};

pub const DEFAULT_WS_CHANNEL_CAPACITY: usize = 256;
pub const DEFAULT_MAX_WS_ATTACHMENT_BYTES: usize = 64 * 1024;
pub const MAX_WS_GROUP_NAME_LEN: usize = 128;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum WsPayload {
    Text(String),
    Binary(Vec<u8>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WsConnectionCommand {
    Send(WsPayload),
    Close { code: u16, reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WsPubSubTarget {
    Connection { conn_id: String },
    Room { project_id: String, room: String },
    Tag { project_id: String, tag: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WsPubSubMessage {
    pub project_id: String,
    pub target: WsPubSubTarget,
    pub payload: WsPayload,
    pub exclude_conn_id: Option<String>,
}

/// Reserved cross-node Pub/Sub boundary for v0.3 distributed WebSocket fan-out.
#[async_trait]
pub trait WsPubSub: Send + Sync {
    async fn publish(&self, registry: &WsHubRegistry, msg: WsPubSubMessage) -> usize;

    async fn close_connection(
        &self,
        registry: &WsHubRegistry,
        project_id: &str,
        conn_id: &str,
        code: u16,
        reason: &str,
    ) -> bool;
}

/// Default single-node in-memory `WsPubSub` implementation.
#[derive(Debug, Default)]
pub struct LocalWsPubSub;

#[async_trait]
impl WsPubSub for LocalWsPubSub {
    async fn publish(&self, registry: &WsHubRegistry, msg: WsPubSubMessage) -> usize {
        registry.deliver_local(&msg)
    }

    async fn close_connection(
        &self,
        registry: &WsHubRegistry,
        project_id: &str,
        conn_id: &str,
        code: u16,
        reason: &str,
    ) -> bool {
        registry.close_local(project_id, conn_id, code, reason)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WsHubStats {
    pub active_sockets: u64,
    pub active_wasm_invocations: u64,
    pub total_connections: u64,
    pub total_messages_in: u64,
    pub total_messages_out: u64,
    pub total_wasm_invocations: u64,
    pub active_rooms: usize,
    pub active_tags: usize,
    pub project_sockets: Option<u64>,
    pub project_rooms: Option<usize>,
    pub project_tags: Option<usize>,
}

struct WsConnEntry {
    project_id: String,
    tx: mpsc::Sender<WsConnectionCommand>,
    rooms: HashSet<String>,
    tags: HashSet<String>,
    attachment: Option<Vec<u8>>,
    _connected_at_ms: i64,
}

#[derive(Default)]
struct WsHubState {
    connections: HashMap<String, WsConnEntry>,
    /// project_id -> room_name -> set of conn_ids
    rooms: HashMap<String, HashMap<String, HashSet<String>>>,
    /// project_id -> tag_name -> set of conn_ids
    tags: HashMap<String, HashMap<String, HashSet<String>>>,
}

/// Local connection & Room/Tag index backing [`WsHub`] and [`WsPubSub`] deliveries.
pub struct WsHubRegistry {
    max_connections: usize,
    state: RwLock<WsHubState>,
    active_sockets: AtomicU64,
    active_wasm_invocations: AtomicU64,
    total_connections: AtomicU64,
    total_messages_in: AtomicU64,
    total_messages_out: AtomicU64,
    total_wasm_invocations: AtomicU64,
}

impl WsHubRegistry {
    fn new(max_connections: usize) -> Self {
        Self {
            max_connections: max_connections.max(16),
            state: RwLock::new(WsHubState::default()),
            active_sockets: AtomicU64::new(0),
            active_wasm_invocations: AtomicU64::new(0),
            total_connections: AtomicU64::new(0),
            total_messages_in: AtomicU64::new(0),
            total_messages_out: AtomicU64::new(0),
            total_wasm_invocations: AtomicU64::new(0),
        }
    }

    /// Deliver a [`WsPubSubMessage`] to local sockets matching its target.
    pub fn deliver_local(&self, msg: &WsPubSubMessage) -> usize {
        let targets: Vec<mpsc::Sender<WsConnectionCommand>> = {
            let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
            match &msg.target {
                WsPubSubTarget::Connection { conn_id } => {
                    if msg.exclude_conn_id.as_deref() == Some(conn_id.as_str()) {
                        Vec::new()
                    } else if let Some(entry) = guard.connections.get(conn_id) {
                        if entry.project_id == msg.project_id {
                            vec![entry.tx.clone()]
                        } else {
                            Vec::new()
                        }
                    } else {
                        Vec::new()
                    }
                }
                WsPubSubTarget::Room { project_id, room } => {
                    let Some(proj_rooms) = guard.rooms.get(project_id) else {
                        return 0;
                    };
                    let Some(members) = proj_rooms.get(room) else {
                        return 0;
                    };
                    members
                        .iter()
                        .filter(|cid| msg.exclude_conn_id.as_deref() != Some(cid.as_str()))
                        .filter_map(|cid| guard.connections.get(cid).map(|e| e.tx.clone()))
                        .collect()
                }
                WsPubSubTarget::Tag { project_id, tag } => {
                    let Some(proj_tags) = guard.tags.get(project_id) else {
                        return 0;
                    };
                    let Some(members) = proj_tags.get(tag) else {
                        return 0;
                    };
                    members
                        .iter()
                        .filter(|cid| msg.exclude_conn_id.as_deref() != Some(cid.as_str()))
                        .filter_map(|cid| guard.connections.get(cid).map(|e| e.tx.clone()))
                        .collect()
                }
            }
        };

        let mut delivered = 0usize;
        let cmd = WsConnectionCommand::Send(msg.payload.clone());
        for tx in targets {
            if tx.try_send(cmd.clone()).is_ok() {
                delivered += 1;
            }
        }
        if delivered > 0 {
            self.total_messages_out
                .fetch_add(delivered as u64, Ordering::Relaxed);
        }
        delivered
    }

    /// Close a locally connected socket if it belongs to `project_id`.
    pub fn close_local(&self, project_id: &str, conn_id: &str, code: u16, reason: &str) -> bool {
        let tx = {
            let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
            guard
                .connections
                .get(conn_id)
                .filter(|e| e.project_id == project_id)
                .map(|e| e.tx.clone())
        };
        if let Some(tx) = tx {
            tx.try_send(WsConnectionCommand::Close {
                code,
                reason: reason.to_string(),
            })
            .is_ok()
        } else {
            false
        }
    }

    fn unregister(&self, conn_id: &str) {
        let mut guard = self.state.write().unwrap_or_else(|e| e.into_inner());
        let Some(entry) = guard.connections.remove(conn_id) else {
            return;
        };
        let pid = &entry.project_id;
        if !entry.rooms.is_empty() {
            if let Some(proj_rooms) = guard.rooms.get_mut(pid) {
                for room in &entry.rooms {
                    if let Some(set) = proj_rooms.get_mut(room) {
                        set.remove(conn_id);
                        if set.is_empty() {
                            proj_rooms.remove(room);
                        }
                    }
                }
                if proj_rooms.is_empty() {
                    guard.rooms.remove(pid);
                }
            }
        }
        if !entry.tags.is_empty() {
            if let Some(proj_tags) = guard.tags.get_mut(pid) {
                for tag in &entry.tags {
                    if let Some(set) = proj_tags.get_mut(tag) {
                        set.remove(conn_id);
                        if set.is_empty() {
                            proj_tags.remove(tag);
                        }
                    }
                }
                if proj_tags.is_empty() {
                    guard.tags.remove(pid);
                }
            }
        }
        self.active_sockets.fetch_sub(1, Ordering::Relaxed);
    }
}

/// RAII guard unregistering a WebSocket connection when its session task exits.
pub struct WsConnGuard {
    registry: Arc<WsHubRegistry>,
    conn_id: String,
}

impl WsConnGuard {
    pub fn conn_id(&self) -> &str {
        &self.conn_id
    }
}

impl Drop for WsConnGuard {
    fn drop(&mut self) {
        self.registry.unregister(&self.conn_id);
    }
}

/// RAII guard tracking active on-demand Wasm WebSocket invocations vs parked idle sockets.
pub struct WsInvocationGuard {
    registry: Arc<WsHubRegistry>,
}

impl Drop for WsInvocationGuard {
    fn drop(&mut self) {
        self.registry
            .active_wasm_invocations
            .fetch_sub(1, Ordering::Relaxed);
    }
}

fn validate_group_name(kind: &str, raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > MAX_WS_GROUP_NAME_LEN {
        return Err(FerroError::InvalidArgument(format!(
            "websocket {kind} name must be 1..={MAX_WS_GROUP_NAME_LEN} characters"
        )));
    }
    if trimmed.chars().any(|c| c.is_control() || c == '\0') {
        return Err(FerroError::InvalidArgument(format!(
            "websocket {kind} name contains invalid control characters"
        )));
    }
    Ok(trimmed.to_string())
}

/// Host-managed WebSocket connection registry, Room/Tag index, attachment store,
/// and hibernation telemetry hub.
pub struct WsHub {
    registry: Arc<WsHubRegistry>,
    pubsub: RwLock<Arc<dyn WsPubSub>>,
}

impl WsHub {
    pub fn new(max_connections: usize) -> Self {
        Self::with_pubsub(max_connections, Arc::new(LocalWsPubSub))
    }

    pub fn with_pubsub(max_connections: usize, pubsub: Arc<dyn WsPubSub>) -> Self {
        Self {
            registry: Arc::new(WsHubRegistry::new(max_connections)),
            pubsub: RwLock::new(pubsub),
        }
    }

    pub fn set_pubsub(&self, pubsub: Arc<dyn WsPubSub>) {
        let mut guard = self.pubsub.write().unwrap_or_else(|e| e.into_inner());
        *guard = pubsub;
    }

    pub fn pubsub(&self) -> Arc<dyn WsPubSub> {
        self.pubsub
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn registry(&self) -> &Arc<WsHubRegistry> {
        &self.registry
    }

    pub fn register_connection(
        &self,
        project_id: &str,
        conn_id: &str,
    ) -> Result<(mpsc::Receiver<WsConnectionCommand>, WsConnGuard)> {
        let (tx, rx) = mpsc::channel(DEFAULT_WS_CHANNEL_CAPACITY);
        {
            let mut guard = self
                .registry
                .state
                .write()
                .unwrap_or_else(|e| e.into_inner());
            if guard.connections.len() >= self.registry.max_connections {
                return Err(FerroError::RateLimited(format!(
                    "websocket connection limit ({}) reached",
                    self.registry.max_connections
                )));
            }
            if guard.connections.contains_key(conn_id) {
                return Err(FerroError::Conflict(format!(
                    "websocket connection '{conn_id}' already registered"
                )));
            }
            guard.connections.insert(
                conn_id.to_string(),
                WsConnEntry {
                    project_id: project_id.to_string(),
                    tx,
                    rooms: HashSet::new(),
                    tags: HashSet::new(),
                    attachment: None,
                    _connected_at_ms: Utc::now().timestamp_millis(),
                },
            );
            self.registry.active_sockets.fetch_add(1, Ordering::Relaxed);
            self.registry
                .total_connections
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok((
            rx,
            WsConnGuard {
                registry: self.registry.clone(),
                conn_id: conn_id.to_string(),
            },
        ))
    }

    pub fn join_room(&self, project_id: &str, conn_id: &str, room: &str) -> Result<bool> {
        let room_name = validate_group_name("room", room)?;
        let mut guard = self
            .registry
            .state
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let Some(entry) = guard.connections.get_mut(conn_id) else {
            return Ok(false);
        };
        if entry.project_id != project_id {
            return Ok(false);
        }
        entry.rooms.insert(room_name.clone());
        guard
            .rooms
            .entry(project_id.to_string())
            .or_default()
            .entry(room_name)
            .or_default()
            .insert(conn_id.to_string());
        Ok(true)
    }

    pub fn leave_room(&self, project_id: &str, conn_id: &str, room: &str) -> Result<bool> {
        let room_name = validate_group_name("room", room)?;
        let mut guard = self
            .registry
            .state
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let Some(entry) = guard.connections.get_mut(conn_id) else {
            return Ok(false);
        };
        if entry.project_id != project_id {
            return Ok(false);
        }
        let removed = entry.rooms.remove(&room_name);
        if removed {
            if let Some(proj_rooms) = guard.rooms.get_mut(project_id) {
                if let Some(set) = proj_rooms.get_mut(&room_name) {
                    set.remove(conn_id);
                    if set.is_empty() {
                        proj_rooms.remove(&room_name);
                    }
                }
                if proj_rooms.is_empty() {
                    guard.rooms.remove(project_id);
                }
            }
        }
        Ok(removed)
    }

    pub fn add_tag(&self, project_id: &str, conn_id: &str, tag: &str) -> Result<bool> {
        let tag_name = validate_group_name("tag", tag)?;
        let mut guard = self
            .registry
            .state
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let Some(entry) = guard.connections.get_mut(conn_id) else {
            return Ok(false);
        };
        if entry.project_id != project_id {
            return Ok(false);
        }
        entry.tags.insert(tag_name.clone());
        guard
            .tags
            .entry(project_id.to_string())
            .or_default()
            .entry(tag_name)
            .or_default()
            .insert(conn_id.to_string());
        Ok(true)
    }

    pub fn set_attachment(
        &self,
        project_id: &str,
        conn_id: &str,
        data: Option<Vec<u8>>,
    ) -> Result<bool> {
        if let Some(ref bytes) = data {
            if bytes.len() > DEFAULT_MAX_WS_ATTACHMENT_BYTES {
                return Err(FerroError::InvalidArgument(format!(
                    "websocket attachment exceeds {DEFAULT_MAX_WS_ATTACHMENT_BYTES} bytes"
                )));
            }
        }
        let mut guard = self
            .registry
            .state
            .write()
            .unwrap_or_else(|e| e.into_inner());
        let Some(entry) = guard.connections.get_mut(conn_id) else {
            return Ok(false);
        };
        if entry.project_id != project_id {
            return Ok(false);
        }
        entry.attachment = data;
        Ok(true)
    }

    pub fn get_attachment(&self, project_id: &str, conn_id: &str) -> Option<Vec<u8>> {
        let guard = self
            .registry
            .state
            .read()
            .unwrap_or_else(|e| e.into_inner());
        guard
            .connections
            .get(conn_id)
            .filter(|e| e.project_id == project_id)
            .and_then(|e| e.attachment.clone())
    }

    pub async fn send(&self, project_id: &str, conn_id: &str, payload: WsPayload) -> Result<bool> {
        let pubsub = self.pubsub();
        let delivered = pubsub
            .publish(
                &self.registry,
                WsPubSubMessage {
                    project_id: project_id.to_string(),
                    target: WsPubSubTarget::Connection {
                        conn_id: conn_id.to_string(),
                    },
                    payload,
                    exclude_conn_id: None,
                },
            )
            .await;
        Ok(delivered > 0)
    }

    pub async fn broadcast_room(
        &self,
        project_id: &str,
        room: &str,
        payload: WsPayload,
        exclude_conn_id: Option<&str>,
    ) -> Result<usize> {
        let room_name = validate_group_name("room", room)?;
        let pubsub = self.pubsub();
        Ok(pubsub
            .publish(
                &self.registry,
                WsPubSubMessage {
                    project_id: project_id.to_string(),
                    target: WsPubSubTarget::Room {
                        project_id: project_id.to_string(),
                        room: room_name,
                    },
                    payload,
                    exclude_conn_id: exclude_conn_id.map(str::to_string),
                },
            )
            .await)
    }

    pub async fn broadcast_tag(
        &self,
        project_id: &str,
        tag: &str,
        payload: WsPayload,
        exclude_conn_id: Option<&str>,
    ) -> Result<usize> {
        let tag_name = validate_group_name("tag", tag)?;
        let pubsub = self.pubsub();
        Ok(pubsub
            .publish(
                &self.registry,
                WsPubSubMessage {
                    project_id: project_id.to_string(),
                    target: WsPubSubTarget::Tag {
                        project_id: project_id.to_string(),
                        tag: tag_name,
                    },
                    payload,
                    exclude_conn_id: exclude_conn_id.map(str::to_string),
                },
            )
            .await)
    }

    pub async fn close(
        &self,
        project_id: &str,
        conn_id: &str,
        code: u16,
        reason: &str,
    ) -> Result<bool> {
        let pubsub = self.pubsub();
        Ok(pubsub
            .close_connection(&self.registry, project_id, conn_id, code, reason)
            .await)
    }

    pub fn begin_wasm_invocation(&self) -> WsInvocationGuard {
        self.registry
            .active_wasm_invocations
            .fetch_add(1, Ordering::Relaxed);
        self.registry
            .total_wasm_invocations
            .fetch_add(1, Ordering::Relaxed);
        WsInvocationGuard {
            registry: self.registry.clone(),
        }
    }

    pub fn record_message_in(&self) {
        self.registry
            .total_messages_in
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn stats(&self, project_id: Option<&str>) -> WsHubStats {
        let guard = self
            .registry
            .state
            .read()
            .unwrap_or_else(|e| e.into_inner());
        let active_rooms: usize = guard.rooms.values().map(|m| m.len()).sum();
        let active_tags: usize = guard.tags.values().map(|m| m.len()).sum();
        let (project_sockets, project_rooms, project_tags) = match project_id {
            Some(pid) => {
                let socks = guard
                    .connections
                    .values()
                    .filter(|e| e.project_id == pid)
                    .count() as u64;
                let rooms = guard.rooms.get(pid).map(|m| m.len()).unwrap_or(0);
                let tags = guard.tags.get(pid).map(|m| m.len()).unwrap_or(0);
                (Some(socks), Some(rooms), Some(tags))
            }
            None => (None, None, None),
        };
        WsHubStats {
            active_sockets: self.registry.active_sockets.load(Ordering::Relaxed),
            active_wasm_invocations: self
                .registry
                .active_wasm_invocations
                .load(Ordering::Relaxed),
            total_connections: self.registry.total_connections.load(Ordering::Relaxed),
            total_messages_in: self.registry.total_messages_in.load(Ordering::Relaxed),
            total_messages_out: self.registry.total_messages_out.load(Ordering::Relaxed),
            total_wasm_invocations: self.registry.total_wasm_invocations.load(Ordering::Relaxed),
            active_rooms,
            active_tags,
            project_sockets,
            project_rooms,
            project_tags,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn room_tag_isolation_attachments_and_cleanup() {
        let hub = WsHub::new(64);
        let (mut rx_a1, g_a1) = hub.register_connection("proj_a", "c1").unwrap();
        let (mut rx_a2, _g_a2) = hub.register_connection("proj_a", "c2").unwrap();
        let (mut rx_b1, _g_b1) = hub.register_connection("proj_b", "c3").unwrap();

        assert!(hub.join_room("proj_a", "c1", "lobby").unwrap());
        assert!(hub.join_room("proj_a", "c2", "lobby").unwrap());
        assert!(hub.join_room("proj_b", "c3", "lobby").unwrap());
        assert!(hub.add_tag("proj_a", "c1", "vip").unwrap());

        // Cross-project join/attachment rejected cleanly
        assert!(!hub.join_room("proj_b", "c1", "lobby").unwrap());
        assert!(hub
            .set_attachment("proj_a", "c1", Some(b"state-1".to_vec()))
            .unwrap());
        assert_eq!(
            hub.get_attachment("proj_a", "c1").as_deref(),
            Some(b"state-1".as_slice())
        );
        assert_eq!(hub.get_attachment("proj_b", "c1"), None);

        // Room fan-out scoped to proj_a and respects exclude_conn_id
        let count = hub
            .broadcast_room("proj_a", "lobby", WsPayload::Text("hi".into()), Some("c1"))
            .await
            .unwrap();
        assert_eq!(count, 1);
        assert!(rx_a1.try_recv().is_err());
        assert_eq!(
            rx_a2.try_recv().unwrap(),
            WsConnectionCommand::Send(WsPayload::Text("hi".into()))
        );
        assert!(rx_b1.try_recv().is_err());

        // Tag fan-out
        let tag_count = hub
            .broadcast_tag("proj_a", "vip", WsPayload::Binary(vec![1, 2]), None)
            .await
            .unwrap();
        assert_eq!(tag_count, 1);
        assert_eq!(
            rx_a1.try_recv().unwrap(),
            WsConnectionCommand::Send(WsPayload::Binary(vec![1, 2]))
        );

        // Guard drop removes c1 from connections, rooms, and tags
        drop(g_a1);
        let st = hub.stats(Some("proj_a"));
        assert_eq!(st.active_sockets, 2);
        assert_eq!(st.project_sockets, Some(1));
        assert_eq!(st.project_tags, Some(0));
    }
}
