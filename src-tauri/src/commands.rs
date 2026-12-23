use mote_core::types::{
    AppSettings, BrokerConfig, HistoryPage, HistoryQuery, PublishPreset, PublishRequest,
    SubscriptionSpec, UiFrame,
};
use tauri::ipc::Channel;
use tauri::State;

use crate::state::AppState;

#[tauri::command]
pub fn list_brokers(state: State<'_, AppState>) -> Result<Vec<BrokerConfig>, String> {
    state.list_brokers()
}

#[tauri::command]
pub async fn save_broker(
    state: State<'_, AppState>,
    config: BrokerConfig,
    password: Option<String>,
) -> Result<BrokerConfig, String> {
    state.save_broker(config, password).await
}

#[tauri::command]
pub async fn delete_broker(state: State<'_, AppState>, broker_id: String) -> Result<(), String> {
    state.delete_broker(broker_id).await
}

#[tauri::command]
pub async fn connect_broker(state: State<'_, AppState>, broker_id: String) -> Result<(), String> {
    state.connect_broker(broker_id).await
}

#[tauri::command]
pub async fn disconnect_broker(
    state: State<'_, AppState>,
    broker_id: String,
) -> Result<(), String> {
    state.disconnect_broker(broker_id).await
}

#[tauri::command]
pub async fn subscribe_topic(
    state: State<'_, AppState>,
    broker_id: String,
    spec: SubscriptionSpec,
) -> Result<(), String> {
    state.subscribe_topic(broker_id, spec).await
}

#[tauri::command]
pub async fn unsubscribe_topic(
    state: State<'_, AppState>,
    broker_id: String,
    topic: String,
) -> Result<(), String> {
    state.unsubscribe_topic(broker_id, topic).await
}

#[tauri::command]
pub async fn publish_message(
    state: State<'_, AppState>,
    request: PublishRequest,
) -> Result<(), String> {
    state.publish_message(request).await
}

#[tauri::command]
pub async fn clear_retained(
    state: State<'_, AppState>,
    broker_id: String,
    topic: String,
    confirm_prod: bool,
) -> Result<(), String> {
    state.clear_retained(broker_id, topic, confirm_prod).await
}

#[tauri::command]
pub fn set_paused(
    state: State<'_, AppState>,
    broker_id: String,
    paused: bool,
) -> Result<(), String> {
    state.set_paused(broker_id, paused)
}

#[tauri::command]
pub fn select_topic(
    state: State<'_, AppState>,
    broker_id: String,
    topic: Option<String>,
) -> Result<(), String> {
    state.select_topic(broker_id, topic)
}

/// Applies a Rust-side topic/payload filter (substring, MQTT wildcard, `/regex/`, JSONPath).
/// Invalid regex / JSONPath returns a clean error string and keeps the previous filter.
#[tauri::command]
pub fn set_filter(
    state: State<'_, AppState>,
    broker_id: String,
    query: String,
) -> Result<(), String> {
    state.set_filter(broker_id, query)
}

/// Paginated search of one broker's opt-in SQLite history (runs on the blocking pool).
#[tauri::command]
pub async fn query_history(
    state: State<'_, AppState>,
    query: HistoryQuery,
) -> Result<HistoryPage, String> {
    state.query_history(query).await
}

/// Exports matching history rows as JSONL text, optionally masking sensitive values.
#[tauri::command]
pub async fn export_history_jsonl(
    state: State<'_, AppState>,
    query: HistoryQuery,
    mask_sensitive: bool,
) -> Result<String, String> {
    state.export_history_jsonl(query, mask_sensitive).await
}

#[tauri::command]
pub fn list_presets(
    state: State<'_, AppState>,
    broker_id: Option<String>,
) -> Result<Vec<PublishPreset>, String> {
    state.list_presets(broker_id)
}

#[tauri::command]
pub fn save_preset(
    state: State<'_, AppState>,
    preset: PublishPreset,
) -> Result<PublishPreset, String> {
    state.save_preset(preset)
}

#[tauri::command]
pub fn delete_preset(state: State<'_, AppState>, preset_id: String) -> Result<(), String> {
    state.delete_preset(preset_id)
}

#[tauri::command]
pub fn import_mqttx_json(
    state: State<'_, AppState>,
    json_content: String,
) -> Result<Vec<BrokerConfig>, String> {
    state.import_mqttx_json(json_content)
}

#[tauri::command]
pub fn get_settings(state: State<'_, AppState>) -> Result<AppSettings, String> {
    state.get_settings()
}

#[tauri::command]
pub fn save_settings(state: State<'_, AppState>, settings: AppSettings) -> Result<(), String> {
    state.save_settings(settings)
}

#[tauri::command]
pub fn subscribe_frames(
    state: State<'_, AppState>,
    broker_id: String,
    on_frame: Channel<UiFrame>,
) -> Result<(), String> {
    state.subscribe_frames(broker_id, on_frame)
}
