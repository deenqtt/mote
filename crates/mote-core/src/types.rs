use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ProtocolScheme {
    #[default]
    Mqtt,
    Mqtts,
    Ws,
    Wss,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum MqttVersion {
    #[serde(rename = "3.1.1")]
    V311,
    #[default]
    #[serde(rename = "5.0")]
    V50,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum BrokerEnvironment {
    #[default]
    Dev,
    Staging,
    Prod,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum PayloadEncoding {
    #[default]
    Utf8,
    Json,
    Binary,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ConnectionStatus {
    #[default]
    Disconnected,
    Connecting,
    Connected,
    Reconnecting,
    Error,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SubscriptionSpec {
    pub id: String,
    pub topic: String,
    pub qos: u8,
    #[serde(default)]
    pub no_local: bool,
    #[serde(default)]
    pub retain_as_published: bool,
    #[serde(default)]
    pub retain_handling: u8,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct LastWillConfig {
    pub topic: String,
    pub payload: String,
    pub qos: u8,
    pub retain: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrokerConfig {
    pub id: String,
    pub name: String,
    pub scheme: ProtocolScheme,
    pub host: String,
    pub port: u16,
    #[serde(default)]
    pub ws_path: Option<String>,
    pub client_id: String,
    pub username: Option<String>,
    /// Keyring reference ID — never store raw secrets in JSON config
    pub secret_ref: Option<String>,
    #[serde(default)]
    pub mqtt_version: MqttVersion,
    #[serde(default = "default_keepalive")]
    pub keep_alive_secs: u16,
    #[serde(default = "default_true")]
    pub clean_session: bool,
    #[serde(default)]
    pub env: BrokerEnvironment,
    #[serde(default)]
    pub read_only: bool,
    #[serde(default)]
    pub allow_insecure_tls: bool,
    #[serde(default)]
    pub ca_cert_path: Option<String>,
    #[serde(default)]
    pub client_cert_path: Option<String>,
    #[serde(default)]
    pub client_key_path: Option<String>,
    #[serde(default)]
    pub pinned_cert_sha256: Option<String>,
    #[serde(default)]
    pub persist_history: bool,
    #[serde(default)]
    pub will: Option<LastWillConfig>,
    #[serde(default)]
    pub subscriptions: Vec<SubscriptionSpec>,
}

fn default_keepalive() -> u16 {
    60
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PublishPreset {
    pub id: String,
    pub broker_id: String,
    pub name: String,
    pub topic: String,
    pub payload: String,
    pub qos: u8,
    pub retain: bool,
    #[serde(default)]
    pub hex_mode: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PublishRequest {
    pub broker_id: String,
    pub topic: String,
    pub payload: String,
    pub qos: u8,
    pub retain: bool,
    #[serde(default)]
    pub hex_mode: bool,
    #[serde(default)]
    pub expand_macros: bool,
    /// Must be explicitly true when publishing to a PROD broker or clearing retained
    #[serde(default)]
    pub confirm_prod: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct MqttV5Meta {
    pub content_type: Option<String>,
    pub response_topic: Option<String>,
    pub message_expiry_interval: Option<u32>,
    pub correlation_data_hex: Option<String>,
    #[serde(default)]
    pub user_properties: Vec<(String, String)>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MessageRecord {
    pub id: u64,
    pub broker_id: String,
    pub topic: String,
    pub ts_ms: i64,
    pub qos: u8,
    pub retain: bool,
    pub outgoing: bool,
    pub size_bytes: usize,
    pub encoding: PayloadEncoding,
    /// UTF-8 string (for Json/Utf8) or base64 (for Binary)
    pub payload_text: String,
    /// Optional hex dump preview for binary payloads
    pub payload_hex: Option<String>,
    pub v5: Option<MqttV5Meta>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopicNodeSnapshot {
    pub segment: String,
    pub full_topic: String,
    pub message_count: u64,
    pub msg_per_sec: f32,
    pub last_ts_ms: i64,
    pub retain: bool,
    pub qos: u8,
    pub encoding: PayloadEncoding,
    pub preview: String,
    pub is_overflow: bool,
    pub children: Vec<TopicNodeSnapshot>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiffEntry {
    pub path: String,
    pub kind: String, // "added" | "removed" | "changed" | "unchanged"
    pub prev_val: Option<String>,
    pub next_val: Option<String>,
    pub numeric_delta: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SparklineSeries {
    pub field: String,
    pub points: Vec<f64>,
    pub min: f64,
    pub max: f64,
    pub avg: f64,
    pub latest: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopicInspectorData {
    pub topic: String,
    pub latest: Option<MessageRecord>,
    pub previous: Option<MessageRecord>,
    pub diff: Vec<DiffEntry>,
    pub sparklines: Vec<SparklineSeries>,
    pub history_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BrokerStats {
    pub broker_id: String,
    pub status: ConnectionStatus,
    pub status_detail: Option<String>,
    pub topic_count: usize,
    pub total_messages: u64,
    pub msg_per_sec: f32,
    pub paused: bool,
    pub buffered_while_paused: u64,
    pub tree_capped: bool,
    pub ring_bytes: usize,
    /// Messages FIFO-evicted from the bounded in-memory ring buffer (NOT transport loss).
    #[serde(default)]
    pub evicted_count: u64,
    /// Inbound messages dropped because the actor-to-coalescer channel was saturated.
    #[serde(default)]
    pub dropped_inbound: u64,
    /// Messages dropped from the opt-in SQLite writer queue because disk writes fell behind.
    #[serde(default)]
    pub history_dropped: u64,
    /// Last error reported by the opt-in SQLite history writer, if any.
    #[serde(default)]
    pub history_error: Option<String>,
    /// True when the OS keyring was unavailable and secrets are stored in session-only memory.
    #[serde(default)]
    pub keyring_ephemeral: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HistoryQuery {
    pub broker_id: String,
    #[serde(default)]
    pub topic_contains: Option<String>,
    #[serde(default)]
    pub payload_contains: Option<String>,
    #[serde(default)]
    pub qos: Option<u8>,
    #[serde(default)]
    pub from_ts_ms: Option<i64>,
    #[serde(default)]
    pub to_ts_ms: Option<i64>,
    #[serde(default = "default_history_limit")]
    pub limit: usize,
    #[serde(default)]
    pub offset: usize,
}

fn default_history_limit() -> usize {
    50
}

impl Default for HistoryQuery {
    fn default() -> Self {
        Self {
            broker_id: String::new(),
            topic_contains: None,
            payload_contains: None,
            qos: None,
            from_ts_ms: None,
            to_ts_ms: None,
            limit: default_history_limit(),
            offset: 0,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct HistoryPage {
    pub rows: Vec<MessageRecord>,
    pub total_matched: u64,
    pub has_more: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UiFrame {
    pub broker_id: String,
    pub stats: BrokerStats,
    pub tree: Vec<TopicNodeSnapshot>,
    pub stream_tail: Vec<MessageRecord>,
    pub inspector: Option<TopicInspectorData>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(rename_all = "camelCase")]
pub struct AppSettings {
    pub theme: String, // "dark" | "light"
    pub privacy_mode: bool,
    pub active_broker_id: Option<String>,
    pub ring_max_messages: usize,
    pub ring_max_bytes: usize,
    pub extra: BTreeMap<String, String>,
}
