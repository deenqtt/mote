# Benchmark Summary — Ubuntu 24.04 LTS (2026-12-22)

Raw dataset: [`2026-12-22-ubuntu2404.csv`](2026-12-22-ubuntu2404.csv)

This report documents empirically measured runtime, throughput, topic-storm, and SQLite storage benchmarks for **Mote `0.1.0`** vs **MQTTX `1.13.0`**, with zero fabricated numbers and explicit separation of memory metrics and message-accounting stages.

---

## 1. Test Environment & Software Versions

| Component | Measured Environment |
| --- | --- |
| **Date** | 2026-12-22 |
| **OS / Kernel** | Ubuntu 24.04.4 LTS (`Linux 7.0.0-44-generic x86_64`) |
| **CPU / RAM** | Intel Core i7-1355U (12 logical CPUs), `15,605 MiB` RAM |
| **Mote Target** | CI-built `Mote 0.1.0` (`Mote_0.1.0_amd64.deb`, unpacked `/usr/bin/mote`, release profile: `lto = true`, `codegen-units = 1`, `opt-level = "z"`, `strip = true`, `panic = "abort"`) |
| **MQTTX Target** | Installed `mqttx 1.13.0` (`amd64`, `/opt/MQTTX/mqttx`), launched with `--ozone-platform=x11` (and tested with `--disable-gpu`) |
| **System WebKitGTK** | `libwebkit2gtk-4.1-0` `2.52.6-0ubuntu0.24.04.1` (`93,416 kB`), `libjavascriptcoregtk-4.1-0` (`31,624 kB`) |
| **MQTT Broker** | Real local Mosquitto `2.0.18` on `127.0.0.1:18899` (`allow_anonymous true`, `max_queued_messages 0`, `max_inflight_messages 0`, `persistence false`) |
| **Rust Toolchain** | `cargo 1.94.1` |
| **Display Isolation** | Headless `Xvfb :99 -screen 0 1920x1080x24 -nolisten tcp`, `GDK_BACKEND=x11`, `XDG_SESSION_TYPE=x11`, unset `WAYLAND_DISPLAY` / `DBUS_SESSION_BUS_ADDRESS` / `XAUTHORITY`, fresh per-trial temp `HOME` & `XDG_*` |

---

## 2. Explicit Metric Definitions (No Ambiguity)

### 2.1 Memory Accounting (`PSS` vs `RSS`, Full Process Tree)
- **PSS (Proportional Set Size):** Private memory + proportional share of shared libraries/pages summed across **every process in the application's process tree** from `/proc/<pid>/smaps_rollup`. This is the primary metric for fair multi-process RAM comparisons.
- **RSS (Resident Set Size):** Total resident pages summed across every process in the tree; double-counts shared pages mapped into multiple child processes (e.g., `libwebkit2gtk`, Chromium libraries).
- **Main-PID-only numbers are rejected:** Measuring only the Rust `mote` host PID (`72.1 MiB` PSS) while ignoring `WebKitWebProcess` (`116.9 MiB` PSS) and `WebKitNetworkProcess` (`14.4 MiB` PSS) would understate true desktop RAM usage.

### 2.2 Message Accounting (`received` vs `processed` vs `displayed` vs `persisted` vs `evicted` vs `dropped`)
- **`received`:** MQTT `PUBLISH` packets read from the TCP socket by `rumqttc` (`MqttBrokerActor`).
- **`processed`:** Packets accepted over the internal broker event channel and ingested into `MessageRing` + `TopicTree`.
- **`displayed`:** Coalesced UI state delivered to the Svelte 5 viewport at `<= 60 Hz` (`UiFrame` contains topic tree snapshots, the newest `STREAM_TAIL_LIMIT = 200` stream entries, and full inspector detail for the 1 selected topic).
- **`persisted`:** Messages committed to the opt-in per-broker WAL SQLite `HistoryDb` (`0` rows in default in-memory mode).
- **`evicted`:** Oldest messages rotated out of the bounded in-memory `MessageRing` (`2,000` messages / `32 MiB` cap) in FIFO order. **Ring eviction is normal bounded-memory rotation, NOT MQTT transport loss.**
- **`dropped`:** Inbound messages dropped before ingestion due to internal backpressure (e.g., `event_tx.try_send()` full when the consumer stalls) or history writer queue saturation (`history_dropped`). True drops must be counted and surfaced honestly to the user.

---

## 3. Head-to-Head Runtime & Package Footprint (Mote 0.1.0 vs MQTTX 1.13.0)

| Metric | Mote 0.1.0 (Tauri + WebKitGTK 4.1) | MQTTX 1.13.0 (Electron + Chromium) | Honest Comparison |
| --- | ---: | ---: | --- |
| **`.deb` installer size** | **3.63 MiB** (`3,802,962 B`) | N/A locally (installed pkg) | — |
| **Unpacked disk footprint** | **8.12 MiB** (`8,511,888 B`) | **343.31 MiB** (`359,989,556 B`) | **42.3× smaller** package *(~2.6× smaller if counting ~122 MiB shared system `libwebkit2gtk-4.1` + `libjavascriptcoregtk-4.1` already present on Ubuntu GNOME)* |
| **Main binary size** | **7.90 MiB** (`8,284,792 B`) | **190.60 MiB** (`199,855,320 B`) + `60.16 MiB` `app.asar` | **24.1× smaller** main executable |
| **Cold startup to X11 map (3 trials)** | **0.166 s** median (`0.163–0.221 s`) | **1.385 s** median (`1.170–1.390 s`); `--disable-gpu`: **1.439 s** (`1.338–1.616 s`) | **~8.3× faster** X11 window creation |
| **Idle process count** | **3 processes** | **6 processes** (single-window) / **7 processes** (w/ first-run Release Note popup) | **2.0×–2.3× fewer** processes |
| **Multi-process Idle RAM — PSS (t+5s median)** | **204.0 MiB** (`208,846 KiB`, range `203.4–205.4`) | **521.7 MiB** (7-proc) / **467.9 MiB** (`--disable-gpu` 6-proc) / **456.7–463.1 MiB** (6-proc single-window) | **2.25×–2.56× lower PSS** *(single-window apples-to-apples: ~204 MiB vs ~460 MiB = **2.25×**)* |
| **Multi-process Idle RAM — PSS (t+20s median)** | **203.6 MiB** (`208,470 KiB`, range `203.0–204.9`) | **521.1 MiB** (7-proc) / **460.1 MiB** (6-proc) | **2.26×–2.56× lower PSS** (both stable over 15s) |
| **Multi-process Idle RAM — RSS (t+5s median)** | **416.1 MiB** (`426,060 KiB`, range `415.9–417.7`) | **1,064.0 MiB** (7-proc) / **885.4 MiB** (6-proc `--disable-gpu`) | **2.13×–2.56× lower RSS** |
| **Binary hardening** | Stripped PIE, Full RELRO (`BIND_NOW`), NX stack, 0 SUID helpers | PIE, RELRO, NX stack + SUID root `chrome-sandbox` (`-rwsr-xr-x`) | Zero SUID sandbox required |

### Per-Process Breakdown (Trial 1, t+5s)

**Mote 0.1.0 (`208,247 KiB` = `203.4 MiB` PSS | `425,832 KiB` = `415.9 MiB` RSS):**
- `mote` (Rust + GTK3 + Tauri host): `73,852 KiB` (`72.1 MiB`) PSS / `167,752 KiB` (`163.8 MiB`) RSS
- `WebKitNetworkProcess`: `14,737 KiB` (`14.4 MiB`) PSS / `48,312 KiB` (`47.2 MiB`) RSS
- `WebKitWebProcess`: `119,658 KiB` (`116.9 MiB`) PSS / `209,768 KiB` (`204.9 MiB`) RSS

**MQTTX 1.13.0 — 6-proc single-window (`--disable-gpu`, `472,208 KiB` = `461.1 MiB` PSS | `893,084 KiB` = `872.2 MiB` RSS):**
- `mqttx` (main/browser): `159,372 KiB` (`155.6 MiB`) PSS / `281,476 KiB` RSS
- `zygote` (2 procs) + worker child: `74,382 KiB` (`72.6 MiB`) PSS / `241,116 KiB` RSS
- `NetworkService` utility: `27,445 KiB` (`26.8 MiB`) PSS / `79,348 KiB` RSS
- `renderer` (main UI): `211,009 KiB` (`206.1 MiB`) PSS / `291,144 KiB` RSS

*(In 7-proc trials where MQTTX auto-opened its first-run "Release Note" window on a fresh `HOME`, a second renderer added `92,917 KiB` = `90.7 MiB` PSS, bringing total PSS to `534,659 KiB` = `522.1 MiB`.)*

---

## 4. Real Mosquitto 2.0.18 TCP Throughput & Pause/Resume (`mote-core` Release Build)

Workload: separate publisher process streaming ~300 B IoT JSON payloads across `411` active topics through real local Mosquitto `2.0.18` (`127.0.0.1:18899`) into `MqttBrokerActor` → `MessageRing` + `TopicTree`, with 60 Hz `UiFrame` build + `serde_json::to_vec` serialization active (except the `no 60Hz` control run).

> **Scope note:** These numbers measure the pure Rust engine + 60 Hz JSON frame serialization (`mote-core` release binary without WebKitGTK DOM painting). They do **not** measure WebKitGTK browser paint FPS under 10,000 msg/s.

| Scenario | Sent / Received (Dropped) | Throughput | Consumer CPU (`1 core`) | Peak Engine RSS (`VmHWM`) | `MessageRing` Final (`len` / `bytes`) | E2E Latency p50 / p99 | 60 Hz Frame JSON (mean / max) |
| --- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **v3.1.1 QoS 0 @ 1,000 msg/s** (10k) | 10,000 / 10,000 (**0**) | `1,000 msg/s` | `27.0%` (`3.11 s`) | `9.64 MB` (`9,876 KiB`) | `2,000` / `0.57 MB` | `0.63 ms` / `4.16 ms` | `2.80 ms` / `5.08 ms` (`215 KB`) |
| **v3.1.1 QoS 0 @ 10,000 msg/s** (100k) | 100,000 / 100,000 (**0**) | `9,968 msg/s` | `30.9%` (`3.56 s`) | `12.18 MB` (`12,472 KiB`) | `2,000` / `0.57 MB` | `13.38 ms` / `32.12 ms` | `2.13 ms` / `4.62 ms` (`217 KB`) |
| **v3.1.1 QoS 0 @ 10,000 msg/s** (no 60 Hz) | 100,000 / 100,000 (**0**) | `9,926 msg/s` | `21.0%` (`2.43 s`) | `10.51 MB` (`10,760 KiB`) | `2,000` / `0.57 MB` | `13.93 ms` / `31.04 ms` | — |
| **v3.1.1 QoS 1 @ 10,000 msg/s** (100k) | 100,000 / 100,000 (**0**) | `10,000 msg/s` | `51.0%` (`5.87 s`) | `12.16 MB` (`12,456 KiB`) | `2,000` / `0.57 MB` | `0.63 ms` / `3.51 ms` | `2.12 ms` / `3.86 ms` (`217 KB`) |
| **v5.0 QoS 0 @ 10,000 msg/s** (100k) | 100,000 / 100,000 (**0**) | `9,968 msg/s` | `36.9%` (`4.25 s`) | `25.74 MB` (`26,360 KiB`) | `2,000` / `0.57 MB` | `13.28 ms` / `31.64 ms` | `2.40 ms` / `4.46 ms` (`217 KB`) |
| **v5.0 QoS 1 @ 10,000 msg/s** (100k) | 100,000 / 100,000 (**0**) | `10,001 msg/s` | `55.9%` (`6.43 s`) | `25.71 MB` (`26,332 KiB`) | `2,000` / `0.57 MB` | `0.67 ms` / `3.61 ms` | `2.42 ms` / `3.85 ms` (`217 KB`) |
| **v3.1.1 QoS 0 Unthrottled Max** (200k) | 200,000 / 200,000 (**0**) | **`145,337 msg/s`** | `89.0%` (`2.56 s`) | `17.56 MB` (`17,984 KiB`) | `2,000` / `0.57 MB` | `178.7 ms` / `233.1 ms` | `1.98 ms` / `4.18 ms` (`216 KB`) |
| **v3.1.1 QoS 1 Unthrottled Max** (200k) | 200,000 / 200,000 (**0**) | **`70,584 msg/s`** | `113.3%` (`4.91 s`) | `14.35 MB` (`14,696 KiB`) | `2,000` / `0.57 MB` | `269.2 ms` / `358.6 ms` | `1.94 ms` / `3.77 ms` (`217 KB`) |

**Pause / Resume Under Live Flood (1.0 s hold at 50% progress):**
- Pause op latency: **`100–471 µs`** (`1,012` to `100,000` messages buffered live without disconnect; frozen tail head ID strictly unchanged).
- Resume op latency: **`293 µs–1.84 ms`** (first live frame JSON in `1.59–4.39 ms`).

---

## 5. 15,000 Random UUID Topic Storm (`TopicTree` Cardinality Defense)

| Variant | Pattern | Rate / Time | Received / Sent (Dropped) | `node_count` (cap `10,000`) | `inline_bytes` (cap `32 MB`) | `<overflow>` Node | Peak Engine RSS |
| --- | --- | :---: | :---: | :---: | :---: | --- | :---: |
| **Direct A** | `storm/<uuid>/val` | `716,522 msg/s` (`20.9 ms`) | `15,000 / 15,000` (`0`) | `4,002` | `0.57 MB` | `storm/<overflow>` (`13,000` msgs) | `29.9 MB` |
| **Direct B** | `storm{0..14}/<uuid>/val` | `203,445 msg/s` (`73.7 ms`) | `15,000 / 15,000` (`0`) | `9,999` | `1.43 MB` | `[]` (LRU evicted stale leaves) | `49.9 MB` |
| **Direct C** | `<uuid>` (flat root) | `761,031 msg/s` (`19.7 ms`) | `15,000 / 15,000` (`0`) | `2,001` | `0.57 MB` | `<overflow>` (`13,000` msgs) | `25.0 MB` |
| **Real TCP A (v0.1.0)** | `storm/<uuid>/val` | `114,735 msg/s` (`92 ms`) | `10,562 / 15,000` (**`4,438` dropped**) | `4,002` | `0.25 MB` | `storm/<overflow>` (`8,562` msgs) | `21.7 MB` |
| **Real TCP B (v0.1.0)** | `storm{0..14}/<uuid>/val` | `22,775 msg/s` (`306 ms`) | `6,964 / 15,000` (**`8,036` dropped**) | `9,999` | `0.62 MB` | `[]` | `41.3 MB` |

> **Honest Bug Highlight (v0.1.0 Baseline):** While `TopicTree` strictly enforced its `<= 10,000` node and `<= 32 MB` caps with zero panics, blasting 15,000 unique topics unthrottled over real TCP while serializing `1.2–3.1 MB` 60 Hz JSON frames (`9.6–32.4 ms` per frame) overflowed the 4,096-slot `event_tx` channel in `v0.1.0`, silently dropping `4,438–8,036` frames. `v0.2.0` adds explicit `dropped_inbound` accounting and throttles oversized tree snapshots.

---

## 6. Storage Benchmarks (`HistoryDb` SQLite WAL + `zstd`)

- **Default in-memory mode (`persist_history = false`):** `0 B` written to disk (`/proc/self/io` `write_bytes` delta = `0 B` after 2,000 inserts into `HistoryDb::open_in_memory()`).
- **Opt-in SQLite WAL (`100,000` IoT JSON payloads, `235.68 MB` raw, `96,909` `zstd`-compressed, 500-row batches):**
  - Insert throughput: **`42,655 rows/s`** (`2.34 s`; batch commit p50 = `9.72 ms`, p99 = `27.48 ms`, max = `29.26 ms`).
  - On-disk size: **`100.53 MB`** `.sqlite` + **`4.92 MB`** `-wal` = **`105.45 MB`** (`2.24×` smaller than raw JSON alone, including B-tree + both composite indexes).
  - Indexed query latency (`EXPLAIN QUERY PLAN` uses composite index `idx_messages_conn_topic_ts` / `idx_messages_conn_ts`, zero full table scans on reads):
    - `query_topic_history(limit=1)`: **`11 µs`** p50 / `15 µs` p99 / `90 µs` max
    - `query_topic_history(limit=100)`: **`716 µs`** p50 / `864 µs` p99 / `977 µs` max
    - `query_topic_history(limit=500)`: **`3.78 ms`** p50 / `6.51 ms` p99 / `9.87 ms` max
    - `query_recent(limit=200)`: **`1.37 ms`** p50 / `1.65 ms` p99 / `2.23 ms` max
- **v0.1.0 WAL Disk Reclamation Bug & Fix:** In initial commit `85268a2`, `prune_and_vacuum(5000, 7)` deleted `95,000 / 100,000` rows in `372 ms` but left `24,799` freelist pages (`96.87 MB`) unreclaimed (`105.45 MB` → `118.05 MB` with `16.00 MB` `-wal`). Commit `7a5bb32` fixed this by draining all rows of `PRAGMA incremental_vacuum;` followed by `PRAGMA wal_checkpoint(TRUNCATE);`, verified by unit test `prune_and_vacuum_reclaims_wal_disk_bytes`.

---

## 7. Real MQTTX Backup Import Benchmark

- Tested on a real `45,913 B` MQTTX backup (`connections` + `subscriptions`): parsed in **`559 µs`**, importing **`14 / 14`** brokers (`10 mqtt`, `3 ws`, `1 mqtts`; `10 v5.0`, `4 v3.1.1`), **`57 / 57`** subscriptions, and **`2`** secrets extracted cleanly out of `BrokerConfig`.

---

## 8. Known Caveats & Methodology Limits

1. **Software Xvfb rendering:** `test-01` ran under headless `Xvfb :99` (no DRI3 GPU acceleration). On a hardware-accelerated Wayland/X11 session, both WebKitGTK 4.1 (`WebKitGPUProcess`) and Electron/Chromium allocate additional GPU/DRM memory.
2. **X11 window-map startup vs full DOM paint:** `xwininfo` records when the top-level X11 window is mapped (`166 ms` Mote vs `1,385 ms` MQTTX); initial WebView DOM paint completes shortly after map.
3. **Engine throughput vs WebKitGTK DOM FPS:** The `1,000–145,337 msg/s` throughput table measures `mote-core` + 60 Hz JSON serialization headlessly, not live WebKitGTK rendering frame rate.
4. **Shared system WebKitGTK:** Mote's `8.12 MiB` unpacked footprint excludes system `libwebkit2gtk-4.1-0` + `libjavascriptcoregtk-4.1-0` (`~122 MiB` preinstalled on Ubuntu GNOME).
