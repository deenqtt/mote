# Changelog

All notable changes to **Mote** will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [0.2.1] — 2026-12-23

### Added
- **Cross-Platform Production Builds & Automated Releases (`.github/workflows/build.yml`):**
  - Linux `amd64` (`.deb` + `.AppImage`), Windows `x64` (`.msi` + `-setup.exe`), and macOS Universal (`Apple Silicon + Intel` `.dmg`), all tested natively in CI before packaging.
  - Cryptographic **SLSA Build Provenance Attestations** (`actions/attest-build-provenance@v2`) and unified `SHA256SUMS.txt` on every release.
  - Native macOS Retina/Universal icon (`src-tauri/icons/icon.icns`).
  - Automated weekly Dependabot updates (`.github/dependabot.yml`) and public security disclosure / verification policy (`SECURITY.md`).

### Security
- **Patched 4 Rust CVEs:**
  - Upgraded `rusqlite` `0.32` → `0.44` (`libsqlite3-sys` `0.30.1` → `0.41.0`, fixing `CVE-2026-119375` / `RUSTSEC-2026-0459`).
  - Upgraded `rumqttc` `0.24.0` → `0.25.1` (`ws_stream_tungstenite` `0.13.0` → `0.15.1` fixing HIGH `RUSTSEC-2026-0694`; removed `rustls 0.22.4` so all TLS runs on `rustls 0.23.49` + `rustls-webpki 0.103.17`, fixing `RUSTSEC-2026-0346` & `0349`).
  - Added audited `.cargo/audit.toml` policy and CI `cargo audit` gate.
- **Patched 3 npm devDependency CVEs:** Upgraded `vitest` `3.0.8` → `4.1.12` (`npm audit --audit-level=moderate` reports `0 vulnerabilities`).
- **Platform & File Hardening:**
  - Split `keyring` Cargo features per target OS (`sync-secret-service` Linux, `apple-native` macOS, `windows-native` Windows).
  - Enforced `0600` permissions on newly opened SQLite history databases and `0700` on newly created history directories on Unix.

---

## [0.2.0] — 2026-12-23

### Added
- **Reproducible Benchmarks (`benchmarks/`):**
  - Isolated loopback Mosquitto configuration (`benchmarks/mosquitto.conf` on `127.0.0.1:18899`).
  - Zero-dependency Python 3 headless `Xvfb` runtime harness (`benchmarks/run_runtime_bench.py`) measuring X11 window-map startup and full multi-process `/proc/<pid>/smaps_rollup` PSS & RSS over `N` trials.
  - Ephemeral Mosquitto + Rust `--release` verification harness (`benchmarks/run_throughput_bench.sh`).
  - Raw 2026-12-22 Ubuntu 24.04.4 LTS dataset (`benchmarks/results/2026-12-22-ubuntu2404.csv`), honest summary (`benchmarks/results/summary.md`), and step-by-step reproduction guide (`benchmarks/README.md`).
- **Documentation & Governance (`docs/`):**
  - Sprint 0 source-code audit baseline (`docs/audit-baseline.md`).
  - Engineering security & safety threat model (`docs/threat-model.md`).
  - Repeatable release verification checklist (`docs/release-checklist.md`).
- **Connection Lifecycle & Protocol Reliability (`mote-core`):**
  - Jittered exponential reconnect backoff (`±20%` jitter, plus deterministic `next_delay_with_jitter` helper).
  - Graceful `DISCONNECT` packet flush (250 ms timeout) on disconnect, shutdown, and reconnect to prevent duplicate sockets and spurious LWT triggers.
  - Fatal vs transient error classification (`is_fatal_connection_error`) halting reconnect storms on MQTT auth rejections (`0x04`/`0x05`) and invalid TLS certificates.
  - Deduplicated auto-resubscribe on `ConnAck` (`dedup_enabled_subscriptions`).
  - Lock-free inbound backpressure drop accounting (`BrokerHandle::dropped_inbound()`).
  - Self-contained TCP & TLS lifecycle integration test suite (`crates/mote-core/tests/connection_lifecycle.rs`).
- **History Browser, Search & Privacy-Aware JSONL Export (`mote-storage`, `src-tauri`, `src/`):**
  - `HistoryDb::search_history` with indexed SQL pagination (`50/page`, max `500`) and streamed `zstd`-aware payload substring search.
  - `HistoryDb::export_jsonl` (up to `5,000` rows per export) with Privacy Mode recursive sensitive-key masking.
  - Corrupt SQLite database non-panic verification test.
  - 5th **History** tab (`HistoryPanel.svelte`) in the Inspector with topic/payload/QoS/time-range filtering, pagination, inline detail view, and 1-click SQLite history opt-in.
- **Honest Overflow, Drop, Storage Error & Ephemeral Keyring Visibility:**
  - `SecretStore::is_ephemeral()` and UI notice when OS keyring falls back to session-only memory storage.
  - `BrokerStats` extended with `evicted_count`, `dropped_inbound`, `history_dropped`, `history_error`, and `keyring_ephemeral` (displayed in `Sidebar.svelte` and `HistoryPanel.svelte`).
  - Inline connection error/reconnecting status bar under the broker selector with 1-click **Reconnect** and **Edit** actions.
- **Rust-Side Filtering (`set_filter` IPC):**
  - Wired `mote-core::filter` via `set_filter` IPC command so Topic Tree JSONPath and Stream filters run on full payloads and full `MessageRing` history instead of 120-char previews or the 200-msg stream tail.
- **First-Run Onboarding (`Onboarding.svelte`):**
  - Calm empty-state onboarding when no brokers are configured, offering 1-click **Connect to Local Broker (`localhost:1883`)**, **Add Custom Broker**, and **Import from MQTTX JSON**.
- **Clean Application Exit Hook (`src-tauri`):**
  - Graceful shutdown hook disconnecting active broker actors and flushing opt-in SQLite history writers on exit.

### Fixed
- **MQTT §4.7.2 Wildcard Compliance:** `#` and `+` filters at level 0 no longer match `$`-prefixed topics (such as `$SYS/...`) unless explicitly filtered with `$SYS/#` or `$SYS/+` (both Rust `mote-core::filter` and frontend `src/lib/format.ts`).
- **Oversized Ring Payload Guard (`crates/mote-core/src/ring.rs`):** A single message exceeding `max_bytes` (`32 MiB`) now increments `evicted_count` without wiping existing valid entries from `MessageRing`.
- **Strict `Clear Retained` Confirmation UX:** UI now always displays a confirmation modal (red high-severity warning on `PROD`, calm confirmation on non-`PROD`) before sending `confirmProd: true`, matching backend `validate_clear_retained_guard`.

---

## [0.1.0] — 2026-12-22

### Added
- Initial release of **Mote** — ultra-lightweight native Rust + Tauri v2 + Svelte 5 MQTT v3.1.1 & v5.0 desktop client (`3.63 MiB` `.deb`, `8.12 MiB` unpacked, `166 ms` cold X11 window map, `204.0 MiB` full 3-process idle PSS on Ubuntu 24.04).
- Pure Rust engine (`crates/mote-core`): `MqttBrokerActor` (`rumqttc` + `rustls`, `mqtt://`, `mqtts://`, `ws://`, `wss://`, custom CA, mTLS, SHA-256 pinning, MQTT v5 subscription options & inbound properties), dual-bounded `MessageRing` (`2,000` msgs / `32 MiB` + zero-disconnect Pause snapshot), cardinality-bounded `TopicTree` (`10,000` nodes, `2,000`-sibling `<overflow>`, LRU eviction, 60-pt numeric sparklines), binary-safe payload sniffer + Hex dump + structural JSON diff, and declarative pure-Rust publish macros (`{{now}}`, `{{iso_now}}`, `{{timestamp}}`, `{{uuid}}`, `{{rand(a,b)}}`, `{{seq}}`).
- Zero-bloat storage (`crates/mote-storage`): `0 B` default disk growth, atomic `0600` JSON configs, OS keyring secrets via `keyring` + `zeroize::Zeroizing`, opt-in WAL SQLite (`HistoryDb`) with composite indexes & `zstd` compression, and 1-click MQTTX JSON importer (`14/14` brokers + `57/57` subscriptions tested).
- Calm 2-pane Svelte 5 desktop UI (`51.8 KiB` gzipped): Live Topic Tree / Timeline Stream (`Ctrl+1` / `Ctrl+2`), Full-width Smart Inspector (`Payload` · `Diff` · `Chart` · `Hex`), Quick Publish bar with presets & replay (`Ctrl+R`), `Ctrl+K` Command Palette, Screen-Share Privacy Mode (`Ctrl+Shift+P`), Dark/Light themes, and backend-enforced `PROD` Publish Guard & `read_only` mode.
- Ubuntu 24.04 GitHub Actions CI building and testing `mote-core`, `mote-storage`, frontend Vitest/Vite, `src-tauri`, and `.deb` packages.

### Fixed (Post-Tag Hotfix `7a5bb32`)
- **SQLite WAL Disk Reclamation:** Drained all rows of `PRAGMA incremental_vacuum;` followed by `PRAGMA wal_checkpoint(TRUNCATE);` in `HistoryDb::prune_and_vacuum` so pruned databases actually shrink on disk (with regression test `prune_and_vacuum_reclaims_wal_disk_bytes`).
- **Topic Tree Overflow Cap Flag:** Set `TopicTree::is_capped()` to `true` when per-parent `max_siblings` routes into `<overflow>`.
- **WebKitGTK 4.1 Dark Mode `<select>` & Favicon:** Added `color-scheme: dark`/`light`, explicit dark `<select>`/`<option>` styling, and `<link rel="icon">` to eliminate the `/favicon.ico` 404 console error.
- **Keyboard Shortcuts & Inbound v5 Metadata:** Wired `Ctrl+Shift+Space`, `Ctrl+L`, `Ctrl+Shift+L`, and `Esc` (clears filter when no modal is open); displayed `contentType`, `messageExpiryInterval`, `responseTopic`, and `correlationDataHex` in the Inspector header.
- **Honest README Benchmarks:** Replaced initial target estimates with empirically measured Mote 0.1.0 vs MQTTX 1.13.0 numbers.
