use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc as std_mpsc;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::Utc;
use mote_core::client::{
    validate_clear_retained_guard, validate_publish_guard, validate_subscribe_topic, BrokerEvent,
    BrokerHandle, MqttBrokerActor,
};
use mote_core::filter::TopicFilter;
use mote_core::ring::{MessageRing, DEFAULT_RING_MAX_BYTES, DEFAULT_RING_MAX_MESSAGES};
use mote_core::tree::TopicTree;
use mote_core::types::{
    AppSettings, BrokerConfig, BrokerStats, ConnectionStatus, HistoryPage, HistoryQuery,
    MessageRecord, PublishPreset, PublishRequest, SubscriptionSpec, TopicInspectorData, TopicNodeSnapshot,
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
/// Total time budget for graceful MQTT `DISCONNECT` flushes during application shutdown.
const SHUTDOWN_ACTOR_TIMEOUT: Duration = Duration::from_secs(1);

/// Shared slot holding the last SQLite history writer error (cleared on the next good write).
type HistoryErrorSlot = Arc<Mutex<Option<String>>>;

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
    history_thread: Option<std::thread::JoinHandle<()>>,
    history_dropped: u64,
    history_error: HistoryErrorSlot,
    history_error_dirty: Arc<AtomicBool>,
    keyring_ephemeral: bool,
    filter: TopicFilter,
}

impl BrokerRuntime {
    fn new(
        config: BrokerConfig,
        ring_max_messages: usize,
        ring_max_bytes: usize,
        keyring_ephemeral: bool,
    ) -> Self {
        let history_error: HistoryErrorSlot = Arc::new(Mutex::new(None));
        let history_error_dirty = Arc::new(AtomicBool::new(false));
        let (history_tx, history_thread) = if config.persist_history {
            match spawn_history_writer(
                &config.id,
                history_error.clone(),
                history_error_dirty.clone(),
            ) {
                Some((tx, th)) => (Some(tx), Some(th)),
                None => (None, None),
            }
        } else {
            (None, None)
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
            history_thread,
            history_dropped: 0,
            history_error,
            history_error_dirty,
            keyring_ephemeral,
            filter: TopicFilter::all(),
        }
    }

    /// Drops the writer's sender (signalling flush + exit) and returns the thread handle so the
    /// caller can `join()` it OUTSIDE the shared-state lock.
    fn stop_history_writer(&mut self) -> Option<std::thread::JoinHandle<()>> {
        self.history_tx = None;
        self.history_thread.take()
    }

    /// Reconciles the SQLite writer with `config.persist_history`.
    /// Returns a handle to join (outside the state lock) when persistence was just disabled.
    fn sync_history_writer(&mut self) -> Option<std::thread::JoinHandle<()>> {
        if self.config.persist_history {
            let alive = self.history_tx.is_some()
                && self.history_thread.as_ref().is_some_and(|t| !t.is_finished());
            if !alive {
                let stale = self.stop_history_writer();
                if let Some(th) = stale {
                    let _ = th.join();
                }
                set_history_error(&self.history_error, &self.history_error_dirty, None);
                if let Some((tx, th)) = spawn_history_writer(
                    &self.config.id,
                    self.history_error.clone(),
                    self.history_error_dirty.clone(),
                ) {
                    self.history_tx = Some(tx);
                    self.history_thread = Some(th);
                }
            }
            None
        } else if self.history_tx.is_some() || self.history_thread.is_some() {
            let th = self.stop_history_writer();
            set_history_error(&self.history_error, &self.history_error_dirty, None);
            th
        } else {
            None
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
                    self.history_dropped = self.history_dropped.saturating_add(1);
                    warn!(
                        broker_id = %self.config.id,
                        "opt-in SQLite history writer disconnected; disabling writer handle"
                    );
                    self.history_tx = None;
                    // The writer thread has already exited; reap it (never blocks long).
                    if let Some(th) = self.history_thread.take() {
                        let _ = th.join();
                    }
                }
            }
        } else if self.config.persist_history {
            // Persistence is opted-in, but the writer failed to start or already exited.
            self.history_dropped = self.history_dropped.saturating_add(1);
        }
    }

    fn set_paused(&mut self, paused: bool) {
        if paused == self.ring.is_paused() {
            return;
        }
        self.ring.set_paused(paused);
        if paused {
            self.frozen_tree = Some(self.tree.snapshot(self.active_filter()));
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

    /// `Some(&filter)` only when a non-trivial filter is set (so `snapshot` skips filtering work).
    fn active_filter(&self) -> Option<&TopicFilter> {
        (!self.filter.is_all()).then_some(&self.filter)
    }

    fn set_filter(&mut self, filter: TopicFilter) {
        self.filter = filter;
        if self.ring.is_paused() {
            self.frozen_tree = Some(self.tree.snapshot(self.active_filter()));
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
                .unwrap_or_else(|| self.tree.snapshot(self.active_filter()))
        } else {
            self.tree.snapshot(self.active_filter())
        };

        let mut stream_tail = self.ring.visible_filtered(&self.filter, STREAM_TAIL_LIMIT);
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
            evicted_count: self.ring.evicted_count(),
            dropped_inbound: self.actor.as_ref().map(|a| a.dropped_inbound()).unwrap_or(0),
            history_dropped: self.history_dropped,
            history_error: self.history_error.lock().ok().and_then(|g| g.clone()),
            keyring_ephemeral: self.keyring_ephemeral,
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
    keyring_ephemeral: bool,
    event_tx: mpsc::Sender<BrokerEvent>,
    inner: Arc<Mutex<SharedState>>,
}

impl AppState {
    /// Initializes persistent stores and loads saved broker metadata (0 connections opened at startup).
    pub fn new() -> Result<(Self, mpsc::Receiver<BrokerEvent>), String> {
        let config_store = ConfigStore::default_location().map_err(|e| e.to_string())?;
        let secret_store = SecretStore::os_keyring_or_memory();
        let keyring_ephemeral = secret_store.is_ephemeral();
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
                BrokerRuntime::new(cfg, ring_max_messages, ring_max_bytes, keyring_ephemeral),
            );
        }

        let (event_tx, event_rx) = mpsc::channel(BROKER_EVENT_CHANNEL_CAP);
        let state = Self {
            config_store,
            secret_store,
            keyring_ephemeral,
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

        let (active_actor, stale_writer) = {
            let mut guard = self.lock_state()?;
            let max_msgs = guard.ring_max_messages;
            let max_bytes = guard.ring_max_bytes;
            if let Some(rt) = guard.brokers.get_mut(&config.id) {
                rt.config = config.clone();
                let stale = rt.sync_history_writer();
                rt.dirty = true;
                (rt.actor.clone(), stale)
            } else {
                guard.brokers.insert(
                    config.id.clone(),
                    BrokerRuntime::new(
                        config.clone(),
                        max_msgs,
                        max_bytes,
                        self.keyring_ephemeral,
                    ),
                );
                (None, None)
            }
        };

        // Persistence just disabled: let in-flight SQLite batches + WAL checkpoint finish
        // without blocking the Tokio runtime or holding the state lock.
        join_history_threads_async(stale_writer.into_iter().collect()).await;

        if let Some(actor) = active_actor {
            let _ = actor.update_config(config.clone()).await;
        }

        Ok(config)
    }

    pub async fn delete_broker(&self, broker_id: String) -> Result<(), String> {
        let (actor, secret_ref, writer) = {
            let mut guard = self.lock_state()?;
            match guard.brokers.remove(&broker_id) {
                Some(mut rt) => {
                    let writer = rt.stop_history_writer();
                    (rt.actor.take(), rt.config.secret_ref.clone(), writer)
                }
                None => (None, None, None),
            }
        };

        if let Some(handle) = actor {
            let _ = handle.shutdown().await;
        }
        join_history_threads_async(writer.into_iter().collect()).await;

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

        // Strict backend guard on EVERY environment: read-only brokers are blocked and an
        // explicit `confirm_prod == true` (UI confirmation modal) is always required.
        validate_clear_retained_guard(&config, &topic, confirm_prod).map_err(|e| e.to_string())?;

        let handle =
            actor.ok_or_else(|| MoteError::NotConnected(broker_id.clone()).to_string())?;
        handle
            .clear_retained(topic, confirm_prod)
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

    /// Compiles and applies a Rust-side topic/payload filter (substring, MQTT wildcard,
    /// `/regex/`, or JSONPath). Invalid queries return a clean error and leave the old filter.
    pub fn set_filter(&self, broker_id: String, query: String) -> Result<(), String> {
        let filter = TopicFilter::parse(&query).map_err(|e| e.to_string())?;
        let mut guard = self.lock_state()?;
        let rt = guard
            .brokers
            .get_mut(&broker_id)
            .ok_or_else(|| format!("broker '{broker_id}' not found"))?;
        rt.set_filter(filter);
        Ok(())
    }

    /// Paginated search over one broker's opt-in SQLite history (blocking; call from
    /// `spawn_blocking`). Returns an empty page when history was never enabled.
    pub fn query_history_blocking(&self, query: HistoryQuery) -> Result<HistoryPage, String> {
        let Some(db) = open_history_for_read(&query.broker_id)? else {
            return Ok(HistoryPage::default());
        };
        db.search_history(&query).map_err(|e| e.to_string())
    }

    /// Exports every row matching `query` (ignoring paging) as newline-delimited JSON.
    pub fn export_history_jsonl_blocking(
        &self,
        query: HistoryQuery,
        mask_sensitive: bool,
    ) -> Result<String, String> {
        let Some(db) = open_history_for_read(&query.broker_id)? else {
            return Ok(String::new());
        };
        db.export_jsonl(&query, mask_sensitive)
            .map_err(|e| e.to_string())
    }

    pub async fn query_history(&self, query: HistoryQuery) -> Result<HistoryPage, String> {
        let this = self.clone();
        tokio::task::spawn_blocking(move || this.query_history_blocking(query))
            .await
            .map_err(|e| format!("history query task failed: {e}"))?
    }

    pub async fn export_history_jsonl(
        &self,
        query: HistoryQuery,
        mask_sensitive: bool,
    ) -> Result<String, String> {
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            this.export_history_jsonl_blocking(query, mask_sensitive)
        })
        .await
        .map_err(|e| format!("history export task failed: {e}"))?
    }

    /// Graceful, bounded shutdown for `RunEvent::Exit`: asks every broker actor to send a
    /// clean MQTT `DISCONNECT` (<= 1 s total), then drops every SQLite writer sender and joins
    /// all `mote-hist-*` threads so in-flight batches + WAL checkpoint finish before exit.
    pub fn shutdown_blocking(&self) {
        let (actors, writers) = {
            let Ok(mut guard) = self.inner.lock() else {
                return;
            };
            let mut actors = Vec::new();
            let mut writers = Vec::new();
            for rt in guard.brokers.values_mut() {
                rt.frame_channel = None;
                if let Some(actor) = rt.actor.take() {
                    actors.push(actor);
                }
                if let Some(th) = rt.stop_history_writer() {
                    writers.push(th);
                }
            }
            (actors, writers)
        };

        if !actors.is_empty() {
            let flush = async move {
                let _ = tokio::time::timeout(SHUTDOWN_ACTOR_TIMEOUT, async {
                    let mut set = tokio::task::JoinSet::new();
                    for actor in actors {
                        set.spawn(async move {
                            let cmd_tx = actor.command_sender();
                            let _ = actor.shutdown().await;
                            // Wait until the actor finishes `disconnect_gracefully()` and exits.
                            cmd_tx.closed().await;
                        });
                    }
                    while set.join_next().await.is_some() {}
                })
                .await;
            };
            tauri::async_runtime::block_on(flush);
        }

        for th in writers {
            if th.join().is_err() {
                warn!("SQLite history writer thread panicked during shutdown");
            }
        }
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

        let mut stale_writers = Vec::new();
        {
            let mut guard = self.lock_state()?;
            let max_msgs = guard.ring_max_messages;
            let max_bytes = guard.ring_max_bytes;
            for cfg in &report.brokers {
                if let Some(rt) = guard.brokers.get_mut(&cfg.id) {
                    rt.config = cfg.clone();
                    stale_writers.extend(rt.sync_history_writer());
                    rt.dirty = true;
                } else {
                    guard.brokers.insert(
                        cfg.id.clone(),
                        BrokerRuntime::new(
                            cfg.clone(),
                            max_msgs,
                            max_bytes,
                            self.keyring_ephemeral,
                        ),
                    );
                }
            }
        }
        for th in stale_writers {
            let _ = th.join();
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

                if rt.history_error_dirty.swap(false, Ordering::AcqRel) {
                    rt.dirty = true;
                }

                let should_send = if rt.ring.is_paused() {
                    if rt.dirty
                        || rt
                            .last_paused_push
                            .is_none_or(|prev| now.duration_since(prev) >= PAUSED_TICK_INTERVAL)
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

fn set_history_error(
    slot: &HistoryErrorSlot,
    dirty_flag: &AtomicBool,
    value: Option<String>,
) {
    if let Ok(mut g) = slot.lock() {
        if *g != value {
            *g = value;
            dirty_flag.store(true, Ordering::Release);
        }
    }
}

/// Joins SQLite writer threads on the blocking pool so the Tokio runtime is never stalled.
async fn join_history_threads_async(threads: Vec<std::thread::JoinHandle<()>>) {
    if threads.is_empty() {
        return;
    }
    let _ = tokio::task::spawn_blocking(move || {
        for th in threads {
            if th.join().is_err() {
                warn!("SQLite history writer thread panicked");
            }
        }
    })
    .await;
}

/// Opens an existing per-broker history DB for reading; `Ok(None)` when it was never created.
fn open_history_for_read(broker_id: &str) -> Result<Option<HistoryDb>, String> {
    if broker_id.trim().is_empty() {
        return Err("history query requires a broker id".to_string());
    }
    let dir = default_history_dir().map_err(|e| e.to_string())?;
    let path = history_db_path(&dir, broker_id);
    if !path.exists() {
        return Ok(None);
    }
    HistoryDb::open(&path).map(Some).map_err(|e| e.to_string())
}

type HistoryWriter = (
    std_mpsc::SyncSender<MessageRecord>,
    std::thread::JoinHandle<()>,
);

/// Spawns a dedicated non-blocking OS thread owning one broker's opt-in WAL SQLite `HistoryDb`.
///
/// Only spawned when `BrokerConfig.persist_history == true` (0 bytes on disk by default).
/// Errors are surfaced through `error_slot` (set on failure, cleared on the next good batch)
/// so the UI never hides a storage failure. Dropping the returned sender makes the thread
/// flush its pending batch, checkpoint the WAL, and exit; callers then `join()` the handle.
fn spawn_history_writer(
    broker_id: &str,
    error_slot: HistoryErrorSlot,
    error_dirty: Arc<AtomicBool>,
) -> Option<HistoryWriter> {
    let dir = match default_history_dir() {
        Ok(dir) => dir,
        Err(err) => {
            warn!(broker_id = %broker_id, error = %err, "unable to resolve history directory");
            set_history_error(
                &error_slot,
                &error_dirty,
                Some(format!("history directory unavailable: {err}")),
            );
            return None;
        }
    };

    let db_path = history_db_path(&dir, broker_id);
    let (tx, rx) = std_mpsc::sync_channel::<MessageRecord>(HISTORY_QUEUE_CAP);
    let bid = broker_id.to_string();
    let thread_error_slot = error_slot.clone();
    let thread_error_dirty = error_dirty.clone();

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
                    set_history_error(
                        &thread_error_slot,
                        &thread_error_dirty,
                        Some(format!("open failed: {err}")),
                    );
                    return;
                }
            };

            let mut batch: Vec<MessageRecord> = Vec::with_capacity(HISTORY_BATCH_SIZE);
            let mut inserts_since_prune: usize = 0;
            let mut last_prune = Instant::now();

            let write_batch = |db: &mut HistoryDb,
                               batch: &mut Vec<MessageRecord>,
                               inserts: &mut usize| {
                match db.insert_batch(batch) {
                    Ok(written) => {
                        *inserts = inserts.saturating_add(written);
                        set_history_error(&thread_error_slot, &thread_error_dirty, None);
                    }
                    Err(err) => {
                        warn!(broker_id = %bid, error = %err, "SQLite batch insert failed");
                        set_history_error(
                            &thread_error_slot,
                            &thread_error_dirty,
                            Some(format!("write failed: {err}")),
                        );
                    }
                }
                batch.clear();
            };

            loop {
                let first = match rx.recv_timeout(HISTORY_FLUSH_INTERVAL) {
                    Ok(rec) => Some(rec),
                    Err(std_mpsc::RecvTimeoutError::Timeout) => None,
                    Err(std_mpsc::RecvTimeoutError::Disconnected) => {
                        // Sender dropped (persistence disabled or app exit): flush and finish.
                        if !batch.is_empty() {
                            write_batch(&mut db, &mut batch, &mut inserts_since_prune);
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
                    write_batch(&mut db, &mut batch, &mut inserts_since_prune);
                }

                if inserts_since_prune >= HISTORY_PRUNE_EVERY_INSERTS
                    || (inserts_since_prune > 0
                        && last_prune.elapsed() >= HISTORY_PRUNE_INTERVAL)
                {
                    if let Err(err) = db.prune_and_vacuum(HISTORY_MAX_ROWS, HISTORY_MAX_AGE_DAYS) {
                        warn!(broker_id = %bid, error = %err, "SQLite prune_and_vacuum failed");
                        set_history_error(
                            &thread_error_slot,
                            &thread_error_dirty,
                            Some(format!("prune failed: {err}")),
                        );
                    }
                    inserts_since_prune = 0;
                    last_prune = Instant::now();
                }
            }

            // Final retention pass + `wal_checkpoint(TRUNCATE)` so the on-disk file is compact
            // and self-contained before the thread (and possibly the process) exits.
            if inserts_since_prune > 0 {
                if let Err(err) = db.prune_and_vacuum(HISTORY_MAX_ROWS, HISTORY_MAX_AGE_DAYS) {
                    warn!(broker_id = %bid, error = %err, "final SQLite checkpoint failed");
                    set_history_error(
                        &thread_error_slot,
                        &thread_error_dirty,
                        Some(format!("prune failed: {err}")),
                    );
                }
            }
        });

    match spawn_res {
        Ok(handle) => Some((tx, handle)),
        Err(err) => {
            warn!(broker_id = %broker_id, error = %err, "failed to spawn SQLite history thread");
            set_history_error(
                &error_slot,
                &error_dirty,
                Some(format!("spawn failed: {err}")),
            );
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
