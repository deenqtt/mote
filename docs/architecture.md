# Mote Systems & Storage Architecture

This document describes the internal architecture of **Mote**, an ultra-lightweight MQTT v3.1.1 & v5.0 desktop workbench built with **Rust**, **Tauri v2**, and **Svelte 5** for Linux (Ubuntu GNOME Wayland) and cross-platform desktops.

---

## 1. Architectural North Star

Electron-based MQTT clients struggle under real IoT and factory telemetry workloads for three structural reasons:
1. **Heavy runtime baseline:** Bundling Chromium, Node.js, and heavy editors (such as Monaco) consumes ~344 MB on disk and ~300–450 MB RAM idle.
2. **Unbounded state & disk growth:** Forwarding every incoming MQTT frame over IPC into reactive JS stores and logging unconditionally to unindexed SQLite causes UI freezes around ~500 msg/s and hundreds of megabytes of silent disk bloat.
3. **Broad attack surface:** Renderer `nodeIntegration` and JS scripting sandboxes (`vm2`) expose the host OS to untrusted broker payloads.

Mote solves this with a **"Thick Rust Engine, Thin Reactive Viewport"** boundary:
- **Rust owns 100% of state, networking, and safety:** MQTT sockets (`rumqttc`), TLS/mTLS (`rustls`), OS keyring secrets, bounded topic trees, bounded ring buffers, payload sniffing, JSON diffing, sparkline extraction, filtering, template macro expansion, PROD guardrails, and opt-in SQLite history.
- **Svelte 5 owns 0% of broker state:** The frontend renders only coalesced snapshots delivered at ≤60 Hz over a Tauri v2 streaming `Channel<UiFrame>`.
- **Zero-bloat default:** `0 bytes` of MQTT message traffic touch disk unless history recording is explicitly enabled per broker.

---

## 2. Workspace & Crate Boundaries

```text
mote/
├── crates/mote-core/       # Pure Rust MQTT engine (zero GUI / Tauri imports)
├── crates/mote-storage/    # Config JSON, OS Keyring, opt-in WAL SQLite, MQTTX importer
├── src-tauri/              # Thin Tauri v2 shell: IPC commands, 60 Hz coalescer, ACLs, Wayland guard
└── src/                    # Svelte 5 + Vite 6 + TypeScript viewport (< 120 KB gzipped)
```

| Crate / Layer | Responsibilities | Strict Boundary Rule |
| --- | --- | --- |
| **`mote-core`** | `types`, `ring`, `tree`, `filter`, `diff`, `macros`, `client` (`MqttBrokerActor`) | Zero `tauri` or UI imports; 100% testable headlessly via `cargo test -p mote-core` |
| **`mote-storage`** | `config_store`, `secrets`, `history_db`, `mqttx_import` | Depends only on `mote-core::types`; zero GUI imports; provides `MemorySecretStore` for headless tests |
| **`mote-tauri` (`src-tauri`)** | App state supervision, Tauri v2 IPC commands, `Channel<UiFrame>` 60 Hz coalescer, capability ACLs, CSP | No business logic duplication; delegates all MQTT, state, and persistence operations to `mote-core` / `mote-storage` |
| **Frontend (`src/`)** | Calm 2-pane UI (`Sidebar`, `Inspector`, `PublishBar`, `CommandPalette`, `Modals`) | Zero raw sockets, zero filesystem access, zero secrets in JS memory |

---

## 3. End-to-End Dataflow & Tokio Actor Pipeline

Each active broker connection runs in an isolated Tokio actor (`MqttBrokerActor`) backed by `rumqttc` (supporting both MQTT v3.1.1 and MQTT v5.0). Disconnected saved brokers consume zero Tokio tasks and only a few kilobytes of configuration metadata.

```mermaid
flowchart LR
    subgraph Core["Rust Tokio Runtime (mote-core)"]
        ACT["MqttBrokerActor\n(rumqttc v3.1.1 / v5 + rustls)"]
        CTRL["BrokerCommand Channel\n(Connect, Pub, Sub, Unsub, ClearRetained)"]
        RING["MessageRing\n(2,000 msgs AND 32 MB cap\n+ Pause Frozen Snapshot)"]
        TREE["TopicTree\n(10k node cap, 2k overflow,\n64 KB inline cap, 60-pt Sparklines)"]
        CTRL --> ACT
        ACT --> RING
        ACT --> TREE
    end

    subgraph Storage["Persistence (mote-storage)"]
        CFG["ConfigStore\n(~/.config/mote/, atomic 0600)"]
        KEY["SecretStore\n(GNOME Keyring + Zeroizing)"]
        DB["HistoryDb (Opt-In)\n(WAL SQLite + zstd + incremental_vacuum)"]
    end

    subgraph Shell["Tauri v2 Shell (src-tauri)"]
        COAL["60 Hz Frame Coalescer\n(16.6 ms tick interval)"]
        CH["tauri::ipc::Channel UiFrame"]
        COAL --> CH
    end

    subgraph UI["WebKitGTK Thin Viewport (Svelte 5)"]
        SIDE["Sidebar\n(Topic Tree / Stream)"]
        INSP["Inspector\n(Payload / Diff / Chart / Hex)"]
        PUB["Quick Publish & Ctrl+K"]
    end

    KEY -. "TLS & Auth (Rust-only)" .-> ACT
    CFG -. "Profiles & Presets" .-> Shell
    ACT -. "Opt-in Batch" .-> DB
    RING --> COAL
    TREE --> COAL
    CH --> SIDE
    CH --> INSP
    PUB -- "Typed IPC invoke" --> CTRL
```

### Protocol & Resilience Details (`crates/mote-core/src/client.rs`)
- **Dual Protocol Support:** Unified wrapper over `rumqttc` v3.1.1 and `rumqttc::v5` over `mqtt://`, `mqtts://`, `ws://`, and `wss://`.
- **TLS / mTLS / Pinning:** Uses `rustls` with support for custom CA certificates, mTLS client cert + key pairs, SHA-256 certificate fingerprint pinning (`pinned_cert_sha256`), and an explicit per-broker opt-in (`allow_insecure_tls`) for self-signed lab/factory brokers.
- **MQTT v5 Native Features:** Exposes subscription options (`no_local`, `retain_as_published`, `retain_handling`), Last Will & Testament (`LastWillConfig`), and message metadata (`content_type`, `response_topic`, `message_expiry_interval`, `correlation_data_hex`, `user_properties`).
- **Exponential Reconnect Backoff:** Automatically reconnects with bounded exponential backoff on dropped VPN/WireGuard or broker connections while reporting clean status transitions (`Disconnected`, `Connecting`, `Connected`, `Reconnecting`, `Error`).
- **Backend-Enforced Safety Guardrails:**
  - If `BrokerConfig.read_only == true`, `Publish` and `ClearRetained` commands are rejected immediately in Rust.
  - If `BrokerConfig.env == BrokerEnvironment::Prod`, `PublishRequest.confirm_prod` must be explicitly `true` (and empty-payload `ClearRetained` calls always require explicit confirmation) — never relying solely on frontend UI checks.

---

## 4. Backpressure, Memory Bounds & 60 Hz UI Coalescer

### 4.1 Dual-Bounded `MessageRing` (`crates/mote-core/src/ring.rs`)
Every broker maintains an in-memory ring buffer enforced by **two simultaneous caps**:
- **Count cap:** default `2,000` messages per broker.
- **Byte cap:** default `32 MB` total payload bytes per broker.

Eviction runs FIFO whenever pushing a new record would exceed *either* cap. This guarantees predictable RAM usage regardless of whether a broker emits tiny 20-byte telemetry frames or large multi-megabyte JSON/binary payloads.

**Pause / Freeze Semantics without Disconnect:**
- Toggling `set_paused(true)` freezes the visible stream and tree snapshot so the engineer can inspect, diff, or copy data without messages scrolling away or getting evicted out from under them.
- The `MqttBrokerActor` remains connected (`PINGREQ`/`PINGRESP` and QoS ACKs continue normally) while tracking `buffered_while_paused`.
- Resuming swaps the live coalesced state back into view in a single frame.

### 4.2 Bounded `TopicTree` & Cardinality Defense (`crates/mote-core/src/tree.rs`)
Unconstrained topic trees crash under buggy IoT firmware that publishes to random UUID topics (`telemetry/<uuid>/data`). `TopicTree` defends against memory exhaustion at three layers:
1. **Per-Parent Fanout Cap (`2,000` siblings):** When a single parent segment accumulates more than 2,000 direct children, additional unseen siblings aggregate into a synthetic `<overflow>` node (`is_overflow: true`) tracking count, rate, and latest preview.
2. **Global Node Cap (`10,000` nodes) + Stale Non-Retained LRU Eviction:** Before dropping new unseen topics into capped mode (`tree_capped: true`), the tree evicts stale, non-retained leaf nodes via LRU so critical new alarms are not starved by ephemeral UUID floods.
3. **Unified Inline Payload Byte Cap (`<= 64 KB` per node):** Each node stores `latest` and `previous` records for instant diffing, but inline payloads retained inside `TopicTree` are bounded so large binary blobs retained across hundreds of idle topics can never bypass the 32 MB ring budget.
4. **Initial Retained-Burst Isolation:** Subscribing to `#` often delivers thousands of stale `retained = true` messages immediately on subscribe. Initial retained messages populate the tree without inflating the rolling `msg/s` EMA rate or injecting fake points into live Sparkline series.
5. **Zero-Config Sparklines:** Numeric leaf fields extracted from JSON or bare numeric payloads maintain a fixed **60-point circular buffer** (`SparklineSeries` with `min`, `max`, `avg`, `latest`) in memory for instant plotting on selection.

### 4.3 60 Hz IPC Coalescer (`src-tauri/src/state.rs`)
Instead of pushing every raw MQTT packet across the WebKitGTK IPC bridge:
- Incoming updates mutate Rust state immediately.
- A background task ticks at **~16.6 ms (≤60 Hz)**, coalesces dirty state into a single `UiFrame` (`stats`, `tree`, `stream_tail`, and `inspector` for the **single currently selected topic**), and pushes it through `tauri::ipc::Channel<UiFrame>`.
- Even at 10,000 msg/s bursts, WebKitGTK receives at most 60 compact frames per second and never locks up.

---

## 5. Filtering, Payload Classification, Diff & Template Macros

- **Multi-Mode Filter (`crates/mote-core/src/filter.rs`):**
  - **Substring:** Case-insensitive match across topic paths and payload previews.
  - **MQTT Wildcards:** Spec-compliant `+` (single-level) and `#` (multi-level) topic matching.
  - **Regex:** `/pattern/` and `/pattern/i` compiled via Rust `regex`.
  - **JSONPath Predicates:** Lightweight field comparisons (`$.temp > 40`, `$.status == "error"`, `$.door_closed == false`, `$.power_w <= 2000`) evaluated directly on parsed JSON payloads.
- **Binary-Safe Payload Sniffer & Diff (`crates/mote-core/src/diff.rs`):**
  - Classifies payloads as `Json`, `Utf8`, or `Binary` — explicitly flagging invalid UTF-8, NUL bytes (`0x00`), or high control-byte ratios as `Binary` so Protobuf/CBOR/raw PLC frames auto-render as formatted Hex + ASCII dumps without JSON parse errors.
  - Computes structural JSON diffs (`compute_diff(prev, next) -> Vec<DiffEntry>`) tagging `added`, `removed`, `changed`, and `unchanged` paths alongside `numeric_delta: Option<f64>` for numeric fields.
- **Declarative Template Macros (`crates/mote-core/src/macros.rs`):**
  - Pure-Rust expansion (zero JS `eval`) for `{{now}}`, `{{iso_now}}`, `{{timestamp}}`, `{{uuid}}`, `{{rand(min,max)}}`, and `{{seq}}`.
  - Separates `expand(template, seq)` (used on publish) from non-mutating `preview(template, seq)` (used while typing) so live validation never increments `{{seq}}`.
  - Supports `parse_hex_payload` for byte-exact binary replay and publishing.

---

## 6. Storage & Migration (`crates/mote-storage`)

| Tier | Location | Default | Bounds & Guarantees |
| --- | --- | --- | --- |
| **Config & Presets** (`config_store.rs`) | `~/.config/mote/{brokers,presets,settings}.json` | Always ON | Atomic `temp file + rename` writes; `0600` Unix permissions; **zero raw passwords** |
| **Secrets** (`secrets.rs`) | OS Keyring (`secret-service` / GNOME Keyring) | Always ON | Accessed via `keyring` crate, wrapped in `zeroize::Zeroizing<String>`; `MemorySecretStore` for headless CI |
| **Live Traffic** (`mote-core`) | RAM (`MessageRing` + `TopicTree`) | Always ON | `0 B` disk; `2,000` msgs / `32 MB` ring + `10,000` node tree cap |
| **Message History** (`history_db.rs`) | Per-broker SQLite DB | **OFF (Opt-In)** | WAL mode, incremental vacuum, composite indexes, `zstd`, strict retention pruning |

### Opt-In WAL SQLite Engine (`crates/mote-storage/src/history_db.rs`)
When `persist_history` is enabled on a broker, `HistoryDb` initializes SQLite with strict PRAGMA ordering:

```sql
-- CRITICAL: Must execute BEFORE the first CREATE TABLE so SQLite enables incremental vacuuming
PRAGMA auto_vacuum = INCREMENTAL;
PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA journal_size_limit = 16777216; -- 16 MB WAL size cap
```

Schema and composite indexes eliminate MQTTX's full-table-scan lag:

```sql
CREATE TABLE IF NOT EXISTS messages (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    broker_id   TEXT    NOT NULL,
    topic       TEXT    NOT NULL,
    ts_ms       INTEGER NOT NULL,
    qos         INTEGER NOT NULL,
    retain      INTEGER NOT NULL,
    outgoing    INTEGER NOT NULL,
    size_bytes  INTEGER NOT NULL,
    encoding    TEXT    NOT NULL,
    compressed  INTEGER NOT NULL DEFAULT 0, -- 1 = zstd (for payloads > 1,024 bytes)
    payload     BLOB    NOT NULL,
    v5_json     TEXT
);

CREATE INDEX IF NOT EXISTS idx_messages_conn_topic_ts
    ON messages (broker_id, topic, ts_ms DESC);

CREATE INDEX IF NOT EXISTS idx_messages_conn_ts
    ON messages (broker_id, ts_ms DESC);
```

- **Batched Writes:** `insert_batch(&[MessageRecord])` wraps multiple rows in a single SQLite transaction.
- **Compression:** Payloads larger than `1,024` bytes are transparently compressed with `zstd`.
- **Automatic Retention Pruning:** `prune_and_vacuum(max_rows, max_age_days)` deletes oldest expired records and runs `PRAGMA incremental_vacuum(200)` to reclaim disk pages without blocking UI reads.

### 1-Click MQTTX JSON Importer (`crates/mote-storage/src/mqttx_import.rs`)
- Parses MQTTX export files (`{ "connections": [...], "subscriptions": [...] }`), tolerating both `camelCase` and `snake_case` fields from MQTTX `ConnectionEntity` / `SubscriptionEntity`.
- Joins subscriptions by `connection_id` / `connectionId`, maps protocol/TLS/mTLS/LWT/MQTT version settings, and extracts credentials into `(secret_ref, password)` tuples saved directly into `SecretStore` (OS keyring) — never persisted in plaintext JSON.

---

## 7. Security Posture & Ubuntu Wayland Mitigations

### 7.1 Tauri v2 Minimal Capability ACLs & CSP
- **Capability ACL (`src-tauri/capabilities/default.json`):** Grants only `core:default` and `dialog:allow-open` (for user-initiated TLS cert picking and MQTTX JSON file import). `shell`, `process`, `http`, and arbitrary `fs` plugins are intentionally omitted.
- **Content Security Policy (`src-tauri/tauri.conf.json`):**
  ```text
  default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src ipc: http://ipc.localhost https://ipc.localhost;
  ```
  External HTTP/WebSocket egress from the WebView is blocked; only Tauri's local IPC origin is permitted.

### 7.2 IPC Command Surface (`src-tauri/src/commands.rs`)
All frontend-to-Rust calls pass through strongly typed Tauri commands (camelCase JS args mapped to snake_case Rust parameters):
- **Brokers:** `list_brokers()`, `save_broker(config, password)`, `delete_broker(broker_id)`, `connect_broker(broker_id)`, `disconnect_broker(broker_id)`, `import_mqttx_json(json_content)` *(accepts JSON text from the browser file picker/paste so zero raw FS ACL is required)*
- **Pub/Sub & View Control:** `subscribe_topic(broker_id, spec)`, `unsubscribe_topic(broker_id, topic)`, `publish_message(request)`, `clear_retained(broker_id, topic, confirm_prod)`, `set_paused(broker_id, paused)`, `select_topic(broker_id, topic)`, `subscribe_frames(broker_id, on_frame: Channel<UiFrame>)`
- **Presets & Settings:** `list_presets(broker_id)`, `save_preset(preset)`, `delete_preset(preset_id)`, `get_settings()`, `save_settings(settings)`

### 7.3 Ubuntu GNOME Wayland & WebKitGTK Hardening
- **NVIDIA + Wayland DMABUF Guard (`src-tauri/src/main.rs`):** On Wayland sessions with the proprietary NVIDIA driver, WebKitGTK 4.1 can render a blank window under DMABUF compositing. Mote detects this before GTK initialization and safely sets `WEBKIT_DISABLE_DMABUF_RENDERER=1` unless already overridden by the user.
- **Native Window Decorations:** Uses `decorations: true` (`1280×800`, min `960×620`) for clean GNOME/Mutter window snapping and fractional scaling.
- **WebView Shortcut Interception:** Capture-phase keydown listeners intercept `Ctrl+R` (preventing WebView page reload) and `Ctrl+P` (preventing the GTK Print dialog) so they execute Mote's **Resend** and **Quick Publish** actions cleanly.

---

## 8. Target Performance Budget

| Metric | MQTTX 1.13.0 *(Observed)* | Mote Target Budget |
| --- | --- | --- |
| **Package / Unpacked Size** | ~115 MB `.deb` / 344 MB unpacked | **8–12 MB** `.deb` / 12–18 MB unpacked |
| **Cold Startup (NVMe)** | 2,500–4,000 ms | **< 350 ms** |
| **Idle RAM (1 Broker)** | 260–420 MB RSS | **35–55 MB** RSS |
| **Active RAM (3 Brokers, 5k Topics)** | 550–900 MB RSS | **65–110 MB** RSS |
| **1,000 msg/s Sustained** | 35–65% CPU, UI stutters | **< 6% CPU**, locked **60 fps** |
| **Disk Growth After 1M Msgs (Default)** | 432 MB+ unindexed SQLite | **0 B** message disk growth |
| **Disk Growth After 1M Msgs (Opt-In 50 MB Cap)** | N/A (unbounded) | **≤ 52 MB** (pruned + `incremental_vacuum`) |
