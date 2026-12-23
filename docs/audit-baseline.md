# Mote — Sprint 0 Source-Code Audit Baseline

**Audit Scope:** Full repository verification against [`MOTE_UPGRADE_ROADMAP.md`](https://github.com/deenqtt/mote)  
**Baseline Commits Audited:** `85268a2` (`v0.1.0` initial release) and `7a5bb32` (WAL reclaim / WebKitGTK / shortcut hotfix)  
**Empirical Evidence Sources:**
- Runtime & binary head-to-head benchmark vs MQTTX 1.13.0 under isolated `Xvfb :99` (Ubuntu 24.04.4 LTS, 3 trials each) — archived in [`../benchmarks/results/2026-12-22-ubuntu2404.csv`](../benchmarks/results/2026-12-22-ubuntu2404.csv) and [`../benchmarks/results/summary.md`](../benchmarks/results/summary.md)
- Live Mosquitto 2.0.18 TCP protocol suite (v3.1.1 & v5.0, 63 PASS / 1 FAIL), 1k/10k/145k msg/s flood tests, 15,000 UUID topic storm, 100,000-row SQLite WAL + `zstd` benchmark, and real MQTTX backup import
- Headless Chrome Playwright E2E test suite against production `vite build` (`dist/`) — 26 scenarios
- Direct source-code inspection across `crates/mote-core/src/`, `crates/mote-storage/src/`, `src-tauri/src/`, and `src/`

---

## 1. Baseline Architecture & Test Suite Inventory (at Commit `7a5bb32`)

| Layer | Files | Baseline Automated Tests (`7a5bb32`) | Key Responsibilities |
| --- | --- | :---: | --- |
| **`crates/mote-core`** | `types.rs`, `ring.rs`, `tree.rs`, `filter.rs`, `diff.rs`, `macros.rs`, `client.rs`, `lib.rs` | **30 unit tests** (`client`: 8, `tree`: 7, `diff`: 4, `filter`: 4, `macros`: 4, `ring`: 3) | Pure Rust MQTT v3.1.1 & v5.0 actor (`rumqttc` + `rustls`), dual-bounded `MessageRing`, bounded `TopicTree` (10k nodes / 2k sibling `<overflow>`), filter parser, binary sniffer / JSON diff, declarative macros |
| **`crates/mote-storage`** | `config_store.rs`, `secrets.rs`, `history_db.rs`, `mqttx_import.rs`, `lib.rs` | **11 unit tests** (`history_db`: 4, `mqttx_import`: 4, `config_store`: 2, `secrets`: 1) | Atomic `0600` JSON configs, OS keyring (`keyring` + `zeroize::Zeroizing`), opt-in WAL SQLite + `zstd`, MQTTX backup importer |
| **`src-tauri`** | `main.rs`, `lib.rs`, `state.rs`, `commands.rs`, `tauri.conf.json`, `capabilities/default.json` | **0 unit tests** (`cargo check` only in CI) | Tauri v2 IPC (18 commands), 60 Hz `Channel<UiFrame>` coalescer, background SQLite writer thread, Wayland/NVIDIA DMABUF guard, CSP & capability ACL |
| **`src/` (Svelte 5)** | `App.svelte`, `Sidebar.svelte`, `TopicTreeNode.svelte`, `Inspector.svelte`, `PublishBar.svelte`, `CommandPalette.svelte`, `Modals.svelte`, `lib/{types,bridge,format}.ts` | **14 Vitest tests** (`src/lib/format.test.ts`) | Thin reactive 2-pane UI (`51.0–51.8 KiB` gzipped at v0.1.0), client-side filter & `DemoEngine` fallback, Privacy Mode, PROD confirm modal |
| **Total Baseline** | — | **55 automated tests** | CI runs Ubuntu 24.04 (`cargo test --workspace --exclude mote-tauri`, `npm run test`, `npm run build`, `cargo check`, `.deb` build) |

### Fixes Already Landed Between `85268a2` and `7a5bb32`
1. **WAL Disk Reclamation (`crates/mote-storage/src/history_db.rs`):** Replaced `PRAGMA incremental_vacuum(200); PRAGMA wal_checkpoint(PASSIVE);` (which left `24,799` freelist pages / `96.87 MB` unreclaimed after deleting 95k/100k rows) with draining `PRAGMA incremental_vacuum;` + `PRAGMA wal_checkpoint(TRUNCATE);` + regression test `prune_and_vacuum_reclaims_wal_disk_bytes`.
2. **`TopicTree::is_capped()` on `<overflow>` (`crates/mote-core/src/tree.rs`):** Set `self.capped = true` when per-parent `max_siblings` (`2,000`) routes into `<overflow>`.
3. **WebKitGTK Dark `<select>` & `/favicon.ico` (`src/app.css`, `index.html`):** Added `color-scheme: dark` / `light` + explicit dark `<select>`/`<option>` styling and favicon link to clear the only console error in E2E.
4. **Missing Shortcuts & Inbound v5 Fields (`src/App.svelte`, `src/components/Inspector.svelte`):** Wired `Ctrl+Shift+Space`, `Ctrl+L`, `Ctrl+Shift+L`, and `Esc` (clears filter when no modal is open), and rendered `contentType`, `messageExpiryInterval`, `responseTopic`, and `correlationDataHex` in the Inspector header.
5. **Measured Benchmarks in `README.md`:** Replaced speculative estimates (`35–55 MB RSS`, `< 6% CPU`) with measured `204.0 MiB` PSS / `416.1 MiB` RSS and `27%` of 1 core.

---

## 2. Roadmap Mapping (`DONE` / `PARTIAL` / `MISSING` / `NOT_APPLICABLE`)

Status reflects the exact state at baseline commit **`7a5bb32`** (prior to the `v0.2.0` remediation sprint), with exact source symbols and tests.

### Section 1 — P0: Reliability & Correctness

| Roadmap Item | Baseline Status (`7a5bb32`) | Code Evidence (Paths & Symbols) | Baseline Tests | Known Gaps & Risks |
| --- | :---: | --- | --- | --- |
| **1.1 MQTT Connection Lifecycle** | **PARTIAL** | `crates/mote-core/src/client.rs`: `MqttBrokerActor::run`, `handle_command`, `handle_poll_outcome`, `ReconnectBackoff`, `ConnectionStatus` (`Disconnected`, `Connecting`, `Connected`, `Reconnecting`, `Error`) | `reconnect_backoff_doubles_and_resets` (`client.rs`); live broker restart tested manually (`test-02`: 1,001 ms reconnect) | 1. `ReconnectBackoff::next_delay` had **no jitter** (retry-storm risk).<br>2. `Disconnect` / `Shutdown` / repeat `Connect` dropped `event_loop` immediately after `client.disconnect()` without flushing `Outgoing::Disconnect` (spurious LWT risk, potential transient duplicate sockets).<br>3. Auth (`BadUserNameOrPassword`, `NotAuthorized`) and TLS certificate errors were treated as transient (`Reconnecting`), causing infinite retry loops instead of terminal `Error`.<br>4. Auto-resubscribe on `ConnAck` did not deduplicate `config.subscriptions`.<br>5. No automated integration tests in `crates/mote-core/tests/` for disconnect, drop/reconnect, auth reject, or invalid TLS. |
| **1.2 QoS, Delivery & Message Loss Definitions** | **PARTIAL** | `crates/mote-core/src/client.rs` (`try_send` at `handle_poll_outcome`), `crates/mote-core/src/ring.rs` (`MessageRing::evicted_count`), `crates/mote-core/src/types.rs` (`BrokerStats`), `src/components/Sidebar.svelte` | `evicts_fifo_by_count_cap`, `evicts_fifo_by_byte_cap` (`ring.rs`); live QoS 0/1/2 + retained tested in `test-02` | 1. `event_tx.try_send` drops under burst/storm (`4,438–8,036 / 15,000` in `test-02` real TCP storm) were logged only at `debug!` with **no counter exposed** in `BrokerStats` or UI.<br>2. `MessageRing::evicted_count` existed in Rust but was **not exposed** in `BrokerStats` or UI, leaving overflow invisible.<br>3. `history_dropped` existed on `BrokerRuntime` (`state.rs`) but was never surfaced to UI.<br>4. MQTT v5 `retain_as_published=true` failed on re-subscribe in `test-02` (63 PASS / 1 FAIL).<br>5. Message accounting glossary (`received` / `processed` / `displayed` / `persisted` / `evicted` / `dropped`) was not formally documented. |
| **1.3 Ring Buffer & Backpressure** | **PARTIAL** | `crates/mote-core/src/ring.rs`: `MessageRing` (`DEFAULT_RING_MAX_MESSAGES = 2_000`, `DEFAULT_RING_MAX_BYTES = 32 MiB`, `push_arc`, `set_paused`, `visible_tail`); `src-tauri/src/state.rs`: `FRAME_INTERVAL = 16ms`, `STREAM_TAIL_LIMIT = 200` | `evicts_fifo_by_count_cap`, `evicts_fifo_by_byte_cap`, `pause_freezes_snapshot_while_counting_live_arrivals` (`ring.rs`) | 1. **Bug in `MessageRing::push_arc`:** If a single message exceeded `max_bytes`, `self.entries.clear()` wiped all existing valid ring entries instead of rejecting/evicting just that oversized message.<br>2. Under 15k-topic storms, `UiFrame` serialized `1.2–3.1 MB` full-tree JSON every 16 ms (`9.6–32.4 ms`), stalling the consumer loop and overflowing `event_tx` (cap `4,096`).<br>3. `BrokerStats` lacked `evicted_count`, `dropped_inbound`, and `history_dropped`. |
| **1.4 Shutdown & Resource Cleanup** | **PARTIAL** | `src-tauri/src/lib.rs` (`tauri::Builder::default().run`), `src-tauri/src/state.rs` (`delete_broker` calls `actor.shutdown()`, `sync_history_writer` drops `history_tx`), `crates/mote-core/src/client.rs` (`BrokerCommand::Shutdown`) | `actor_enforces_prod_guard_end_to_end` calls `handle.shutdown()` (`client.rs`) | No explicit Tauri window-close / `RunEvent::Exit` shutdown hook in `src-tauri/src/lib.rs` to gracefully disconnect all active `MqttBrokerActor` instances, flush pending SQLite history batches, and join writer threads on app exit under high traffic. |

### Section 2 — P0: Reproducible Benchmarks

| Roadmap Item | Baseline Status (`7a5bb32`) | Code Evidence | Baseline Tests | Known Gaps & Risks |
| --- | :---: | --- | --- | --- |
| **2.x `benchmarks/` Harness, Config, Raw CSV & Methodology** | **MISSING** | Ad-hoc scratch reports existed outside the repo (`test-01`, `test-02`), while `benchmarks/` directory did not exist in the repository. | None in repo | No committed `benchmarks/mosquitto.conf`, `run_runtime_bench.py`, `run_throughput_bench.sh`, raw CSV, or `benchmarks/README.md` allowing external engineers to reproduce Mote vs MQTTX numbers. |

### Section 3 — P1: History & Observability

| Roadmap Item | Baseline Status (`7a5bb32`) | Code Evidence (Paths & Symbols) | Baseline Tests | Known Gaps & Risks |
| --- | :---: | --- | --- | --- |
| **3.x SQLite Schema, Pruning, History Browser, Search, Export & Error Visibility** | **PARTIAL** | `crates/mote-storage/src/history_db.rs`: `HistoryDb::open`, `insert_batch`, `query_topic_history`, `query_recent`, `prune_and_vacuum`, `count_messages`; `src-tauri/src/state.rs`: `spawn_history_writer` | `pragmas_composite_indexes_and_zstd_roundtrip`, `prune_and_vacuum_enforces_age_and_row_caps`, `prune_and_vacuum_reclaims_wal_disk_bytes`, `multi_broker_isolation_and_binary_hex_roundtrip` (`history_db.rs`) | 1. **Write-only in Tauri:** `src-tauri/src/commands.rs` exposed **no** `query_history` or `export_history_jsonl` command; users could not browse or search persisted SQLite rows in the UI.<br>2. **No full-text/filtered search or pagination API** (`search_history` with topic, payload substring across `zstd` blobs, QoS, time range, offset/limit).<br>3. **Hidden storage failures:** `spawn_history_writer` logged SQLite open/write/prune errors via `warn!` only — `history_error` was never sent back to `AppState` or shown in UI.<br>4. **No corrupt-DB regression test** (`open_corrupt_database_returns_error_without_panic`).<br>5. `DELETE FROM messages WHERE ts_ms < ?1` performs a table scan (`SCAN messages` in `EXPLAIN QUERY PLAN`) because no standalone `ts_ms` index exists. |

### Section 4 — P1: Topic Tree & Filtering

| Roadmap Item | Baseline Status (`7a5bb32`) | Code Evidence (Paths & Symbols) | Baseline Tests | Known Gaps & Risks |
| --- | :---: | --- | --- | --- |
| **4.x Topic Tree Cardinality, MQTT Wildcard Spec & Rust-Side Filtering** | **PARTIAL** | `crates/mote-core/src/tree.rs` (`TopicTree`, `DEFAULT_MAX_NODES = 10_000`, `DEFAULT_MAX_SIBLINGS = 2_000`, `OVERFLOW_SEGMENT = "<overflow>"`); `crates/mote-core/src/filter.rs` (`FilterQuery`, `mqtt_topic_matches`); `src/lib/format.ts` (`matchesFilter`, `filterTopicTree`) | 7 tree tests (`tree.rs`) + 4 filter tests (`filter.rs`) + 4 Vitest filter tests (`format.test.ts`) | 1. **Rust filter unused by Tauri:** `src-tauri/src/state.rs` called `self.tree.snapshot(None)` unfiltered; filtering ran client-side in `Sidebar.svelte`.<br>2. **Tree-mode JSONPath truncation bug:** `filterTopicTree` evaluated JSONPath against `node.preview` (truncated at `120` chars in `tree.rs:461`), causing valid JSON payloads `> 120` chars to fail `JSON.parse`.<br>3. **Stream-mode filter cap:** Client-side stream filter searched only `STREAM_TAIL_LIMIT = 200` messages, missing the remaining `1,800` ring entries.<br>4. **MQTT §4.7.2 violation:** `mqtt_topic_matches` matched `#` and `+` against `$SYS/...` topics (spec requires `#`/`+` at level 0 to NOT match `$`-prefixed topics unless explicit `$SYS/...`). |

### Section 5 — P1: Security & Safety

| Roadmap Item | Baseline Status (`7a5bb32`) | Code Evidence (Paths & Symbols) | Baseline Tests | Known Gaps & Risks |
| --- | :---: | --- | --- | --- |
| **5.x Secrets, TLS/mTLS, PROD Guard, Privacy Mode & Threat Model** | **PARTIAL** | `crates/mote-storage/src/secrets.rs` (`SecretStore`, `KeyringBackend`, `MemorySecretStore`, `os_keyring_or_memory`); `crates/mote-storage/src/config_store.rs` (`0o600` atomic `rename`); `crates/mote-core/src/client.rs` (`build_tls_config`, `PinnedSha256CertVerifier`, `validate_publish_guard`, `validate_clear_retained_guard`); `src-tauri/capabilities/default.json`; `src-tauri/tauri.conf.json` (CSP); `src/lib/format.ts` (`SENSITIVE_KEYS`, `maskHost`, `maskSensitiveValue`) | `memory_secret_store_crud_and_zeroizing`, `atomic_config_roundtrip_and_unix_permissions`, `blocks_publish_and_clear_on_read_only_broker`, `prod_broker_requires_explicit_confirm_prod`, `empty_retained_clear_requires_confirmation_even_on_dev`, `builds_ws_and_wss_endpoint_urls_and_tls_configs`, `actor_enforces_prod_guard_end_to_end` | 1. **Silent keyring fallback:** When OS keyring is unavailable (headless/missing D-Bus Secret Service), `SecretStore::os_keyring_or_memory()` fell back to in-memory storage with only a `warn!` log — no `is_ephemeral()` flag exposed to UI.<br>2. **Clear Retained UX mismatch:** Backend `validate_clear_retained_guard` strictly requires `confirm_prod = true` even on non-PROD brokers, whereas UI only showed a confirmation modal on PROD brokers.<br>3. **No live TLS invalid-cert rejection test** in CI (only config-builder unit tests).<br>4. **No `docs/threat-model.md`** documenting boundaries, mitigations, and non-goals.<br>5. `dialog:allow-open` declared in `capabilities/default.json` is not invoked by the frontend. |

### Section 6 — P1: UX & Onboarding

| Roadmap Item | Baseline Status (`7a5bb32`) | Code Evidence (Paths & Symbols) | Baseline Tests | Known Gaps & Risks |
| --- | :---: | --- | --- | --- |
| **6.x First-Run Flow, Actionable Errors, Shortcuts & Accessibility** | **PARTIAL** | `src/App.svelte`, `src/components/Sidebar.svelte`, `src/components/Inspector.svelte`, `src/components/PublishBar.svelte`, `src/components/CommandPalette.svelte`, `src/components/Modals.svelte` | 26 headless Chrome E2E scenarios (`test-03`: 25 PASS, 1 minor `/favicon.ico` 404 fixed in `7a5bb32`) | 1. **No dedicated first-run onboarding screen** when `brokers.length === 0` (no 1-click Local Mosquitto setup / custom broker / MQTTX import hero state).<br>2. **Connection error visibility:** `stats.statusDetail` lacked a calm inline error/reconnecting action bar directly under the broker selector with 1-click Reconnect / Edit.<br>3. **Keyboard shortcuts:** `7a5bb32` wired `Ctrl+Shift+Space`, `Ctrl+L`, `Ctrl+Shift+L`, and `Esc` clear-filter; `Ctrl+Shift+F` (Format JSON) remains button-only.<br>4. **LWT editor & outbound MQTT v5 properties:** Supported in Rust types/inbound display, but no UI editor for LWT or outbound v5 publish metadata yet. |

### Section 7 — P1: Cross-Platform & Release Engineering

| Roadmap Item | Baseline Status (`7a5bb32`) | Code Evidence | Baseline Tests | Known Gaps & Risks |
| --- | :---: | --- | --- | --- |
| **7.x Supported Platforms, CI, Packaging, Changelog & Release Checklist** | **PARTIAL** | `.github/workflows/build.yml` (Ubuntu 24.04 CI + `.deb` artifact upload); `src-tauri/tauri.conf.json` (`targets: ["deb", "appimage"]`) | CI passes on Ubuntu 24.04 (`Mote_0.1.0_amd64.deb` verified `3.63 MiB`) | 1. Only **Ubuntu 24.04 (`x86_64`)** is tested & packaged in CI; Windows and macOS are **not yet CI-verified or packaged** (and `README.md` appropriately focuses on Linux).<br>2. No `CHANGELOG.md` or `docs/release-checklist.md`.<br>3. No automated clean-install VM/container smoke check in release workflow. |

### Section 8 — P2: Product Differentiators (Deferred Until P0/P1 Solid)

| Roadmap Item | Baseline Status (`7a5bb32`) | Notes |
| --- | :---: | --- |
| Scripting / Automation / Scenario Runner | **MISSING** | Deliberately out of scope for v0.1/v0.2 (anti-bloat guardrail; declarative pure-Rust macros cover common dynamic publish payloads). |
| Payload Decoder / Plugin System (Protobuf/CBOR) | **MISSING** | Binary payloads auto-route safely to Hex dump (`diff.rs`); schema plugins deferred to P2. |
| Realtime Dual-Stream / Topic Compare | **MISSING** | Single-topic previous-vs-latest structural JSON diff is implemented (`diff.rs`); cross-topic compare deferred to P2. |
| Workspace Export/Import (with Secret Protection) | **PARTIAL** | 1-click MQTTX JSON import is implemented (`mqttx_import.rs`); native Mote workspace export/import deferred to P2. |
| Configurable Telemetry Dashboard / CLI | **MISSING** | Intentionally non-goal for v0.1/v0.2 (`SparklineSeries` provides lightweight per-topic 60-pt trend charts). |

### Section 9 — Minimum Test Matrix Coverage (at Baseline `7a5bb32`)

| Area | Minimum Scenario | Baseline Coverage (`7a5bb32`) |
| --- | --- | --- |
| **Connection** | Broker down then up | Manual/ad-hoc (`test-02` only) — **MISSING in `cargo test`** |
| **Network** | Flap without duplicate sockets/subs | **MISSING** |
| **QoS** | QoS 0/1/2 semantics | Manual/ad-hoc (`test-02` only) |
| **Session** | Retained & reconnect | Manual/ad-hoc (`test-02`); `retain_as_published` re-sub quirk open |
| **Burst** | High traffic & full ring/tree | Unit (`ring.rs`, `tree.rs`) + ad-hoc (`test-02`); silent `try_send` drop bug |
| **Payload** | Large JSON & binary | Unit (`diff.rs`, `ring.rs`); oversized single payload wipes ring bug |
| **Topic** | Thousands of topics & wildcards | Unit (`tree.rs`, `filter.rs`); MQTT §4.7.2 `$SYS` bug |
| **Storage** | Disk full / corrupt DB | **MISSING** (no corrupt-DB test; hidden writer errors) |
| **Security** | Invalid TLS / secrets in logs | Config unit test only — **MISSING live invalid-TLS test** |
| **Shutdown** | Exit under high traffic | **MISSING** (no Tauri exit cleanup hook) |
| **Platform** | Clean install | Manual `.deb` unpack verified (`test-01`), no repeatable release checklist |

---

## 3. v0.2.0 Remediation Plan (Mapped to P0 & P1 Workstreams)

To close every P0 and P1 gap identified above without a disruptive rewrite or breaking existing MQTT contracts:

1. **P0 Reliability & Protocol Compliance (`crates/mote-core`):**
   - Add ±20% jittered `ReconnectBackoff` (plus deterministic test helper), graceful 250 ms `DISCONNECT` flush on disconnect/shutdown/reconnect, fatal vs transient error classification (`is_fatal_connection_error`), deduplicated re-subscribe (`dedup_enabled_subscriptions`), and lock-free `BrokerHandle::dropped_inbound()` accounting.
   - Fix `MessageRing::push_arc` so a single oversized message (`> max_bytes`) increments `evicted_count` without wiping valid ring entries.
   - Enforce MQTT §4.7.2 (`#`/`+` never match `$`-prefixed topics unless explicit `$SYS/...`) in `mote-core::filter`.
   - Add self-contained TCP/TLS integration test suite (`crates/mote-core/tests/connection_lifecycle.rs`) covering graceful `DISCONNECT`, double connect, drop/reconnect deduplication, fatal `CONNACK` `0x04`/`0x05`, invalid TLS rejection, and full-channel drop accounting.
2. **P0/P1 Tauri Runtime, Rust-Side Filtering & Clean Shutdown (`src-tauri`):**
   - Wire `set_filter`, `query_history`, and `export_history_jsonl` IPC commands; run `mote-core::filter` against full payloads and all 2,000 ring records in Rust (eliminating the 120-char JSONPath bug and 200-row stream cap).
   - Populate `BrokerStats.{evicted_count, dropped_inbound, history_dropped, history_error, keyring_ephemeral}` honestly on every frame and throttle huge tree snapshot bursts.
   - Add clean app-exit shutdown hook (`RunEvent::ExitRequested` / `Exit`) to disconnect actors and flush SQLite writers cleanly.
3. **P1 Storage History Search, Export & Keyring Visibility (`crates/mote-storage`):**
   - Add `HistoryDb::search_history` (indexed SQL pagination + streamed `zstd`-aware payload search), `HistoryDb::export_jsonl` (with Privacy Mode recursive key masking), corrupt-DB non-panic test, and `SecretStore::is_ephemeral()`.
4. **P1 Calm 2-Pane UI, History Browser & First-Run Onboarding (`src/`):**
   - Surface honest ring-eviction, backpressure-drop, SQLite storage error, and ephemeral-keyring indicators plus inline connection error/reconnect controls in `Sidebar.svelte`.
   - Always confirm `clear_retained` (strong red warning on PROD, calm confirm on non-PROD) matching backend `validate_clear_retained_guard`.
   - Add 5th **History** tab (`HistoryPanel.svelte`) with filters, 50/page pagination, and Privacy-aware JSONL export.
   - Add `Onboarding.svelte` when `brokers.length === 0` (1-click `localhost:1883`, Add Custom Broker, Import MQTTX JSON).
5. **P0 Benchmarks & P1 Security/Release Docs (`benchmarks/`, `docs/`, `CHANGELOG.md`):**
   - Commit reproducible `benchmarks/` harness (`mosquitto.conf`, `run_runtime_bench.py`, `run_throughput_bench.sh`, raw CSV, honest summary & README).
   - Commit `docs/audit-baseline.md`, `docs/threat-model.md`, `docs/release-checklist.md`, and `CHANGELOG.md`.
