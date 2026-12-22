use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::Utc;
use mote_core::client::{
    validate_clear_retained_guard, validate_publish_guard, validate_subscribe_topic, BrokerEvent,
    BrokerHandle, MqttBrokerActor,
};
use mote_core::ring::{MessageRing, DEFAULT_RING_MAX_BYTES, DEFAULT_RING_MAX_MESSAGES};
use mote_core::tree::TopicTree;
use mote_core::types::{
    AppSettings, BrokerConfig, BrokerEnvironment, BrokerStats, ConnectionStatus, MessageRecord,
    PublishPreset, PublishRequest, SubscriptionSpec, TopicInspectorData, TopicNodeSnapshot,
    UiFrame,
};
use mote_core::MoteError;
use mote_storage::{
    default_history_dir, import_mqttx_str_into_stores, ConfigStore, HistoryDb, SecretStore,
};
use tauri::ipc::Channel;
use tokio::sync::mpsc;
use tokio::time::MissedTickBehavior;
use tracing::{debug, info, warn};
use uuid::Uuid;
use zeroize::Zeroizing;

/// Capacity of the shared async event channel from `MqttBrokerActor` tasks to the coalescer.
const BROKER_EVENT_CHANNEL_CAP: usize = 4_096;
/// Maximum number of stream messages included in each coalesced `UiFrame`.
const STREAM_TAIL_LIMIT: usize = 200;
/// 60 Hz UI frame coalescer interval (~16 ms).
const FRAME_INTERVAL: Duration = Duration::from_millis(16);
/// Quiet 2 Hz update cadence while paused so `bufferedWhilePaused` stays fresh without flooding IPC.
const PAUSED_TICK_INTERVAL: Duration = Duration::from_millis(500);
/// Maximum number of queued `BrokerEvent`s drained per coalescer loop turn before yielding to ticks.
const MAX_EVENTS_PER_DRAIN: usize = 256;

/// Bounded queue capacity for the opt-in SQLite writer thread.
const HISTORY_QUEUE_CAP: usize = 8_192;
/// Maximum records per SQLite batch transaction.
const HISTORY_BATCH_SIZE: usize = 500;
/// Maximum flush delay for opt-in SQLite batching.
const HISTORY_FLUSH_INTERVAL: Duration = Duration::from_millis(500);
/// Default retention caps for opt-in SQLite history (anti-bloat guarantee).
const HISTORY_MAX_ROWS: usize = 50_000;
const HISTORY_MAX_AGE_DAYS: u32 = 7;
const HISTORY_PRUNE_EVERY_INSERTS: usize = 5_000;
const HISTORY_PRUNE_INTERVAL: Duration = Duration::from_secs(60);

struct BrokerRuntime {
    config: BrokerConfig,
    status: ConnectionStatus,
    status_detail: Option<String>,
    tree: TopicTree,
    ring: MessageRing,
    selected_topic: Option<String>,
    actor: Option<BrokerHandle>,
    frame_channel: Option<Channel<UiFrame>>,
    dirty: bool,
    last_paused_push: Option<Instant>,
    frozen_tree: Option<Vec<TopicNodeSnapshot>>,
    frozen_inspector: Option<TopicInspectorData>,
    history_tx: Option<std_mpsc::SyncSender<MessageRecord>>,
    history_dropped: u64,
}

impl BrokerRuntime {
    fn new(config: BrokerConfig, ring_max_messages: usize, ring_max_bytes: usize) -> Self {
        let history_tx = if config.persist_history {
            spawn_history_writer(&config.id)
        } else {
            None
        };
        Self {
            config,
            status: ConnectionStatus::Disconnected,
            status_detail: None,
            tree: TopicTree::default(),
            ring: MessageRing::new(ring_max_messages, ring_max_bytes),
            selected_topic: None,
            actor: None,
            frame_channel: None,
            dirty: false,
            last_paused_push: None,
            frozen_tree: None,
            frozen_inspector: None,
            history_tx,
            history_dropped: 0,
        }
    }

    fn sync_history_writer(&mut self) {
        if self.config.persist_history && self.history_tx.is_none() {
            self.history_tx = spawn_history_writer(&self.config.id);
        } else if !self.config.persist_history && self.history_tx.is_some() {
            // Dropping the sender signals the background writer thread to flush and exit cleanly.
            self.history_tx = None;
        }
    }

    fn record_history(&mut self, record: MessageRecord) {
        if let Some(tx) = &self.history_tx {
            match tx.try_send(record) {
                Ok(()) => {}
                Err(std_mpsc::TrySendError::Full(_)) => {
                    self.history_dropped = self.history_dropped.saturating_add(1);
                }
                Err(std_mpsc::TrySendError::Disconnected(_)) => {
                    warn!(
                        broker_id = %self.config.id,
                        "opt-in SQLite history writer disconnected; disabling writer handle"
                    );
                    self.history_tx = None;
                }
            }
        }
    }

    fn set_paused(&mut self, paused: bool) {
        if paused == self.ring.is_paused() {
            return;
        }
        self.ring.set_paused(paused);
        if paused {
            self.frozen_tree = Some(self.tree.snapshot(None));
            self.frozen_inspector = self
                .selected_topic
                .as_deref()
                .and_then(|t| self.tree.inspect(t));
            self.last_paused_push = Some(Instant::now());
        } else {
            self.frozen_tree = None;
            self.frozen_inspector = None;
            self.last_paused_push = None;
        }
        self.dirty = true;
    }

    fn select_topic(&mut self, topic: Option<String>) {
        self.selected_topic = topic;
        if self.ring.is_paused() {
            self.frozen_inspector = self
                .selected_topic
                .as_deref()
                .and_then(|t| self.tree.inspect(t));
        }
        self.dirty = true;
    }

    fn build_frame(&self) -> UiFrame {
        let now_ms = Utc::now().timestamp_millis();
        let paused = self.ring.is_paused();

        let tree = if paused {
            self.frozen_tree
                .clone()
                .unwrap_or_else(|| self.tree.snapshot(None))
        } else {
            self.tree.snapshot(None)
        };

        let mut stream_tail = self.ring.visible_tail(STREAM_TAIL_LIMIT);
        stream_tail.reverse(); // Newest first for the Stream viewport.

        let inspector = if paused {
            self.frozen_inspector.clone()
        } else {
            self.selected_topic
                .as_deref()
                .and_then(|t| self.tree.inspect(t))
        };

        let stats = BrokerStats {
            broker_id: self.config.id.clone(),
            status: self.status,
            status_detail: self.status_detail.clone(),
            topic_count: self.tree.node_count(),
            total_messages: self.tree.total_messages(),
            msg_per_sec: self.tree.global_msg_per_sec(now_ms),
            paused,
            buffered_while_paused: self.ring.buffered_while_paused(),
            tree_capped: self.tree.is_capped(),
            ring_bytes: self.ring.bytes(),
        };

        UiFrame {
            broker_id: self.config.id.clone(),
            stats,
            tree,
            stream_tail,
            inspector,
        }
    }
}

struct SharedState {
    brokers: HashMap<String, BrokerRuntime>,
    ring_max_messages: usize,
    ring_max_bytes: usize,
}

/// Shared Tauri application state managing broker actors, bounded in-memory telemetry,
/// OS keyring secrets, atomic config storage, opt-in SQLite history, and 60 Hz UI frames.
#[derive(Clone)]
pub struct AppState {
    config_store: ConfigStore,
    secret_store: SecretStore,
    event_tx: mpsc::Sender<BrokerEvent>,
    inner: Arc<Mutex<SharedState>>,
}

impl AppState {
    /// Initializes persistent stores and loads saved broker metadata (0 connections opened at startup).
    pub fn new() -> Result<(Self, mpsc::Receiver<BrokerEvent>), String> {
        let config_store = ConfigStore::default_location().map_err(|e| e.to_string())?;
        let secret_store = SecretStore::os_keyring_or_memory();
        let settings = config_store.load_settings().map_err(|e| e.to_string())?;
        let saved_brokers = config_store.load_brokers().map_err(|e| e.to_string())?;

        let ring_max_messages = if settings.ring_max_messages > 0 {
            settings.ring_max_messages
        } else {
            DEFAULT_RING_MAX_MESSAGES
        };
        let ring_max_bytes = if settings.ring_max_bytes > 0 {
            settings.ring_max_bytes
        } else {
            DEFAULT_RING_MAX_BYTES
        };

        let mut brokers = HashMap::with_capacity(saved_brokers.len());
        for cfg in saved_brokers {
            brokers.insert(
                cfg.id.clone(),
                BrokerRuntime::new(cfg, ring_max_messages, ring_max_bytes),
            );
        }

        let (event_tx, event_rx) = mpsc::channel(BROKER_EVENT_CHANNEL_CAP);
        let state = Self {
            config_store,
            secret_store,
            event_tx,
            inner: Arc::new(Mutex::new(SharedState {
                brokers,
                ring_max_messages,
                ring_max_bytes,
            })),
        };

        Ok((state, event_rx))
    }

    pub fn list_brokers(&self) -> Result<Vec<BrokerConfig>, String> {
        self.config_store.load_brokers().map_err(|e| e.to_string())
    }

    pub async fn save_broker(
        &self,
        mut config: BrokerConfig,
        password: Option<String>,
    ) -> Result<BrokerConfig, String> {
        if config.id.trim().is_empty() {
            config.id = Uuid::new_v4().to_string();
        }
        if config.client_id.trim().is_empty() {
            let short = &Uuid::new_v4().simple().to_string()[..8];
            config.client_id = format!("mote-{short}");
        }

        if let Some(raw_pw) = password {
            let secret = Zeroizing::new(raw_pw);
            if !secret.is_empty() {
                let key = config
                    .secret_ref
                    .clone()
                    .unwrap_or_else(|| SecretStore::secret_ref_for_broker(&config.id));
                self.secret_store
                    .set(&key, secret.as_str())
                    .map_err(|e| e.to_string())?;
                config.secret_ref = Some(key);
            }
        }

        self.config_store
            .upsert_broker(config.clone())
            .map_err(|e| e.to_string())?;

        let active_actor = {
            let mut guard = self.lock_state()?;
            let max_msgs = guard.ring_max_messages;
            let max_bytes = guard.ring_max_bytes;
            if let Some(rt) = guard.brokers.get_mut(&config.id) {
                rt.config = config.clone();
                rt.sync_history_writer();
                rt.dirty = true;
                rt.actor.clone()
            } else {
                guard.brokers.insert(
                    config.id.clone(),
                    BrokerRuntime::new(config.clone(), max_msgs, max_bytes),
                );
                None
            }
        };

        if let Some(actor) = active_actor {
            let _ = actor.update_config(config.clone()).await;
        }

        Ok(config)
    }

    pub async fn delete_broker(&self, broker_id: String) -> Result<(), String> {
        let (actor, secret_ref) = {
            let mut guard = self.lock_state()?;
            match guard.brokers.remove(&broker_id) {
                Some(rt) => (rt.actor, rt.config.secret_ref),
                None => (None, None),
            }
        };

        if let Some(handle) = actor {
            let _ = handle.shutdown().await;
        }

        if let Some(key) = secret_ref {
            if let Err(err) = self.secret_store.delete(&key) {
                warn!(broker_id = %broker_id, error = %err, "failed to delete broker secret from keyring");
            }
        }

        self.config_store
            .delete_broker(&broker_id)
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    pub async fn connect_broker(&self, broker_id: String) -> Result<(), String> {
        let (handle, secret_ref) = {
            let mut guard = self.lock_state()?;
            let rt = guard
                .brokers
                .get_mut(&broker_id)
                .ok_or_else(|| format!("broker '{broker_id}' not found"))?;
            let secret_ref = rt.config.secret_ref.clone();
            let handle = match &rt.actor {
                Some(existing) => existing.clone(),
                None => {
                    let spawned =
                        MqttBrokerActor::spawn(rt.config.clone(), self.event_tx.clone());
                    rt.actor = Some(spawned.clone());
                    spawned
                }
            };
            rt.status = ConnectionStatus::Connecting;
            rt.status_detail = None;
            rt.dirty = true;
            (handle, secret_ref)
        };

        let password: Option<String> = match secret_ref {
            Some(ref key) => self
                .secret_store
                .get(key)
                .map_err(|e| e.to_string())?
                .map(|z| z.as_str().to_string()),
            None => None,
        };

        handle.connect(password).await.map_err(|e| e.to_string())
    }

    pub async fn disconnect_broker(&self, broker_id: String) -> Result<(), String> {
        let handle = {
            let mut guard = self.lock_state()?;
            let Some(rt) = guard.brokers.get_mut(&broker_id) else {
                return Ok(());
            };
            rt.dirty = true;
            rt.actor.clone()
        };

        if let Some(actor) = handle {
            actor.disconnect().await.map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    pub async fn subscribe_topic(
        &self,
        broker_id: String,
        mut spec: SubscriptionSpec,
    ) -> Result<(), String> {
        validate_subscribe_topic(&spec.topic).map_err(|e| e.to_string())?;
        if spec.id.trim().is_empty() {
            spec.id = Uuid::new_v4().to_string();
        }

        let (updated_config, actor) = {
            let mut guard = self.lock_state()?;
            let rt = guard
                .brokers
                .get_mut(&broker_id)
                .ok_or_else(|| format!("broker '{broker_id}' not found"))?;
            if let Some(existing) = rt
                .config
                .subscriptions
                .iter_mut()
                .find(|s| s.topic == spec.topic)
            {
                *existing = spec.clone();
            } else {
                rt.config.subscriptions.push(spec.clone());
            }
            rt.dirty = true;
            (rt.config.clone(), rt.actor.clone())
        };

        self.config_store
            .upsert_broker(updated_config.clone())
            .map_err(|e| e.to_string())?;

        if let Some(handle) = actor {
            match handle.subscribe(spec).await {
                Ok(()) => {}
                Err(MoteError::NotConnected(_)) => {
                    let _ = handle.update_config(updated_config).await;
                }
                Err(err) => return Err(err.to_string()),
            }
        }

        Ok(())
    }

    pub async fn unsubscribe_topic(&self, broker_id: String, topic: String) -> Result<(), String> {
        let (updated_config, actor) = {
            let mut guard = self.lock_state()?;
            let rt = guard
                .brokers
                .get_mut(&broker_id)
                .ok_or_else(|| format!("broker '{broker_id}' not found"))?;
            rt.config.subscriptions.retain(|s| s.topic != topic);
            rt.dirty = true;
            (rt.config.clone(), rt.actor.clone())
        };

        self.config_store
            .upsert_broker(updated_config.clone())
            .map_err(|e| e.to_string())?;

        if let Some(handle) = actor {
            match handle.unsubscribe(topic).await {
                Ok(()) => {}
                Err(MoteError::NotConnected(_)) => {
                    let _ = handle.update_config(updated_config).await;
                }
                Err(err) => return Err(err.to_string()),
            }
        }

        Ok(())
    }

    pub async fn publish_message(&self, request: PublishRequest) -> Result<(), String> {
        let (config, actor) = {
            let guard = self.lock_state()?;
            let rt = guard
                .brokers
                .get(&request.broker_id)
                .ok_or_else(|| format!("broker '{}' not found", request.broker_id))?;
            (rt.config.clone(), rt.actor.clone())
        };

        // Strict backend-enforced PROD / read-only / topic / QoS guard (defense in depth).
        validate_publish_guard(&config, &request).map_err(|e| e.to_string())?;

        let handle =
            actor.ok_or_else(|| MoteError::NotConnected(request.broker_id.clone()).to_string())?;
        handle.publish(request).await.map_err(|e| e.to_string())?;
        Ok(())
    }

    pub async fn clear_retained(
        &self,
        broker_id: String,
        topic: String,
        confirm_prod: bool,
    ) -> Result<(), String> {
        let (config, actor) = {
            let guard = self.lock_state()?;
            let rt = guard
                .brokers
                .get(&broker_id)
                .ok_or_else(|| format!("broker '{broker_id}' not found"))?;
            (rt.config.clone(), rt.actor.clone())
        };

        // Always block read-only brokers and enforce explicit `confirm_prod` on PROD brokers.
        // For non-PROD brokers, the dedicated `clear_retained` UI action already represents
        // an explicit user intent, so we allow it once topic and read-only checks pass.
        let effective_confirm = confirm_prod || config.env != BrokerEnvironment::Prod;
        validate_clear_retained_guard(&config, &topic, effective_confirm)
            .map_err(|e| e.to_string())?;

        let handle =
            actor.ok_or_else(|| MoteError::NotConnected(broker_id.clone()).to_string())?;
        handle
            .clear_retained(topic, effective_confirm)
            .await
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    pub fn set_paused(&self, broker_id: String, paused: bool) -> Result<(), String> {
        let mut guard = self.lock_state()?;
        let rt = guard
            .brokers
            .get_mut(&broker_id)
            .ok_or_else(|| format!("broker '{broker_id}' not found"))?;
        rt.set_paused(paused);
        Ok(())
    }

    pub fn select_topic(&self, broker_id: String, topic: Option<String>) -> Result<(), String> {
        let mut guard = self.lock_state()?;
        let rt = guard
            .brokers
            .get_mut(&broker_id)
            .ok_or_else(|| format!("broker '{broker_id}' not found"))?;
        rt.select_topic(topic);
        Ok(())
    }

    pub fn list_presets(&self, broker_id: Option<String>) -> Result<Vec<PublishPreset>, String> {
        let presets = self.config_store.load_presets().map_err(|e| e.to_string())?;
        match broker_id.filter(|id| !id.is_empty()) {
            Some(bid) => Ok(presets
                .into_iter()
                .filter(|p| p.broker_id.is_empty() || p.broker_id == bid)
                .collect()),
            None => Ok(presets),
        }
    }

    pub fn save_preset(&self, mut preset: PublishPreset) -> Result<PublishPreset, String> {
        if preset.id.trim().is_empty() {
            preset.id = Uuid::new_v4().to_string();
        }
        self.config_store
            .upsert_preset(preset.clone())
            .map_err(|e| e.to_string())?;
        Ok(preset)
    }

    pub fn delete_preset(&self, preset_id: String) -> Result<(), String> {
        self.config_store
            .delete_preset(&preset_id)
            .map_err(|e| e.to_string())?;
        Ok(())
    }

    pub fn import_mqttx_json(&self, json_content: String) -> Result<Vec<BrokerConfig>, String> {
        let report =
            import_mqttx_str_into_stores(&json_content, &self.config_store, &self.secret_store)
                .map_err(|e| e.to_string())?;

        info!(
            brokers = report.brokers_imported,
            subscriptions = report.subscriptions_imported,
            secrets = report.secrets_migrated,
            "imported MQTTX profiles into config & keyring stores"
        );

        let mut guard = self.lock_state()?;
        let max_msgs = guard.ring_max_messages;
        let max_bytes = guard.ring_max_bytes;
        for cfg in &report.brokers {
            if let Some(rt) = guard.brokers.get_mut(&cfg.id) {
                rt.config = cfg.clone();
                rt.sync_history_writer();
                rt.dirty = true;
            } else {
                guard.brokers.insert(
                    cfg.id.clone(),
                    BrokerRuntime::new(cfg.clone(), max_msgs, max_bytes),
                );
            }
        }

        Ok(report.brokers)
    }

    pub fn get_settings(&self) -> Result<AppSettings, String> {
        self.config_store
            .load_settings()
            .map_err(|e| e.to_string())
    }

    pub fn save_settings(&self, settings: AppSettings) -> Result<(), String> {
        self.config_store
            .save_settings(&settings)
            .map_err(|e| e.to_string())?;

        let max_msgs = if settings.ring_max_messages > 0 {
            settings.ring_max_messages
        } else {
            DEFAULT_RING_MAX_MESSAGES
        };
        let max_bytes = if settings.ring_max_bytes > 0 {
            settings.ring_max_bytes
        } else {
            DEFAULT_RING_MAX_BYTES
        };

        let mut guard = self.lock_state()?;
        guard.ring_max_messages = max_msgs;
        guard.ring_max_bytes = max_bytes;
        for rt in guard.brokers.values_mut() {
            rt.ring.set_limits(max_msgs, max_bytes);
        }
        Ok(())
    }

    pub fn subscribe_frames(
        &self,
        broker_id: String,
        on_frame: Channel<UiFrame>,
    ) -> Result<(), String> {
        let initial_frame = {
            let mut guard = self.lock_state()?;
            let rt = guard
                .brokers
                .get_mut(&broker_id)
                .ok_or_else(|| format!("broker '{broker_id}' not found"))?;
            let frame = rt.build_frame();
            rt.frame_channel = Some(on_frame.clone());
            rt.dirty = false;
            frame
        };

        on_frame.send(initial_frame).map_err(|e| e.to_string())?;
        Ok(())
    }

    fn apply_broker_event(&self, event: BrokerEvent) {
        let Ok(mut guard) = self.inner.lock() else {
            return;
        };

        match event {
            BrokerEvent::StatusChanged {
                broker_id,
                status,
                detail,
            } => {
                if let Some(rt) = guard.brokers.get_mut(&broker_id) {
                    rt.status = status;
                    rt.status_detail = detail;
                    rt.dirty = true;
                }
            }
            BrokerEvent::MessageReceived(record) | BrokerEvent::MessagePublished(record) => {
                if let Some(rt) = guard.brokers.get_mut(&record.broker_id) {
                    rt.tree.ingest(&record);
                    if rt.config.persist_history {
                        rt.record_history(record.clone());
                    }
                    rt.ring.push(record);
                    rt.dirty = true;
                }
            }
        }
    }

    fn flush_coalesced_frames(&self) {
        let pending: Vec<(String, Channel<UiFrame>, UiFrame)> = {
            let Ok(mut guard) = self.inner.lock() else {
                return;
            };
            let now = Instant::now();
            let mut out = Vec::new();

            for (id, rt) in guard.brokers.iter_mut() {
                let Some(channel) = rt.frame_channel.clone() else {
                    continue;
                };

                let should_send = if rt.ring.is_paused() {
                    if rt.dirty {
                        rt.last_paused_push = Some(now);
                        true
                    } else if rt
                        .last_paused_push
                        .map_or(true, |prev| now.duration_since(prev) >= PAUSED_TICK_INTERVAL)
                    {
                        rt.last_paused_push = Some(now);
                        true
                    } else {
                        false
                    }
                } else {
                    rt.dirty
                };

                if should_send {
                    let frame = rt.build_frame();
                    rt.dirty = false;
                    out.push((id.clone(), channel, frame));
                }
            }
            out
        };

        let mut closed_brokers = Vec::new();
        for (broker_id, channel, frame) in pending {
            if let Err(err) = channel.send(frame) {
                debug!(broker_id = %broker_id, error = %err, "UI frame channel closed; detaching");
                closed_brokers.push(broker_id);
            }
        }

        if !closed_brokers.is_empty() {
            if let Ok(mut guard) = self.inner.lock() {
                for broker_id in closed_brokers {
                    if let Some(rt) = guard.brokers.get_mut(&broker_id) {
                        rt.frame_channel = None;
                    }
                }
            }
        }
    }

    fn lock_state(&self) -> Result<std::sync::MutexGuard<'_, SharedState>, String> {
        self.inner
            .lock()
            .map_err(|_| "application state lock poisoned".to_string())
    }
}

/// Background event ingestion + 60 Hz `Channel<UiFrame>` coalescer loop.
///
/// Drains inbound `BrokerEvent`s in bounded batches so high-frequency MQTT traffic (10k msg/s)
/// can never starve the 60 Hz UI frame tick, while keeping WebKitGTK IPC strictly capped at
/// <= 60 frames/sec per subscribed broker.
pub async fn run_event_and_frame_loop(state: AppState, mut event_rx: mpsc::Receiver<BrokerEvent>) {
    let mut ticker = tokio::time::interval(FRAME_INTERVAL);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            maybe_event = event_rx.recv() => {
                match maybe_event {
                    Some(first) => {
                        state.apply_broker_event(first);
                        for _ in 1..MAX_EVENTS_PER_DRAIN {
                            match event_rx.try_recv() {
                                Ok(ev) => state.apply_broker_event(ev),
                                Err(_) => break,
                            }
                        }
                    }
                    None => break,
                }
            }
            _ = ticker.tick() => {
                state.flush_coalesced_frames();
            }
        }
    }
}

/// Spawns a dedicated non-blocking OS thread owning one broker's opt-in WAL SQLite `HistoryDb`.
///
/// Only spawned when `BrokerConfig.persist_history == true` (0 bytes on disk by default).
fn spawn_history_writer(broker_id: &str) -> Option<std_mpsc::SyncSender<MessageRecord>> {
    let dir = match default_history_dir() {
        Ok(dir) => dir,
        Err(err) => {
            warn!(broker_id = %broker_id, error = %err, "unable to resolve history directory");
            return None;
        }
    };

    let db_path = history_db_path(&dir, broker_id);
    let (tx, rx) = std_mpsc::sync_channel::<MessageRecord>(HISTORY_QUEUE_CAP);
    let bid = broker_id.to_string();

    let spawn_res = std::thread::Builder::new()
        .name(format!("mote-hist-{}", sanitize_filename(&bid)))
        .spawn(move || {
            let mut db = match HistoryDb::open(&db_path) {
                Ok(db) => db,
                Err(err) => {
                    warn!(
                        broker_id = %bid,
                        path = %db_path.display(),
                        error = %err,
                        "failed to open opt-in SQLite history database"
                    );
                    return;
                }
            };

            let mut batch: Vec<MessageRecord> = Vec::with_capacity(HISTORY_BATCH_SIZE);
            let mut inserts_since_prune: usize = 0;
            let mut last_prune = Instant::now();

            loop {
                let first = match rx.recv_timeout(HISTORY_FLUSH_INTERVAL) {
                    Ok(rec) => Some(rec),
                    Err(std_mpsc::RecvTimeoutError::Timeout) => None,
                    Err(std_mpsc::RecvTimeoutError::Disconnected) => {
                        if !batch.is_empty() {
                            let _ = db.insert_batch(&batch);
                        }
                        break;
                    }
                };

                if let Some(rec) = first {
                    batch.push(rec);
                    while batch.len() < HISTORY_BATCH_SIZE {
                        match rx.try_recv() {
                            Ok(next) => batch.push(next),
                            Err(_) => break,
                        }
                    }
                }

                if !batch.is_empty() {
                    match db.insert_batch(&batch) {
                        Ok(written) => {
                            inserts_since_prune = inserts_since_prune.saturating_add(written);
                        }
                        Err(err) => {
                            warn!(broker_id = %bid, error = %err, "SQLite batch insert failed");
                        }
                    }
                    batch.clear();
                }

                if inserts_since_prune >= HISTORY_PRUNE_EVERY_INSERTS
                    || (inserts_since_prune > 0
                        && last_prune.elapsed() >= HISTORY_PRUNE_INTERVAL)
                {
                    if let Err(err) = db.prune_and_vacuum(HISTORY_MAX_ROWS, HISTORY_MAX_AGE_DAYS) {
                        warn!(broker_id = %bid, error = %err, "SQLite prune_and_vacuum failed");
                    }
                    inserts_since_prune = 0;
                    last_prune = Instant::now();
                }
            }
        });

    match spawn_res {
        Ok(_) => Some(tx),
        Err(err) => {
            warn!(broker_id = %broker_id, error = %err, "failed to spawn SQLite history thread");
            None
        }
    }
}

fn history_db_path(base_dir: &std::path::Path, broker_id: &str) -> PathBuf {
    base_dir.join(format!("{}.sqlite", sanitize_filename(broker_id)))
}

fn sanitize_filename(input: &str) -> String {
    let cleaned: String = input
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .take(48)
        .collect();
    if cleaned.is_empty() {
        "broker".to_string()
    } else {
        cleaned
    }
}
