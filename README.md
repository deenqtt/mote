<div align="center">

# Mote

**Ultra-lightweight native MQTT workbench for live IoT systems on Linux**

[![Rust + Tauri v2](https://img.shields.io/badge/Rust%20%2B%20Tauri-v2-CE422B?style=flat-square&logo=rust&logoColor=white)](https://v2.tauri.app/)
[![Svelte 5](https://img.shields.io/badge/UI-Svelte%205-FF3E00?style=flat-square&logo=svelte&logoColor=white)](https://svelte.dev/)
[![MQTT v3.1.1 & v5.0](https://img.shields.io/badge/MQTT-v3.1.1%20%26%20v5.0-660066?style=flat-square&logo=eclipsemosquitto&logoColor=white)](https://mqtt.org/)
[![Ubuntu / Linux](https://img.shields.io/badge/Platform-Ubuntu%20%2F%20Linux-E95420?style=flat-square&logo=ubuntu&logoColor=white)](https://ubuntu.com/)
[![License: MIT](https://img.shields.io/badge/License-MIT-334155?style=flat-square)](LICENSE)

*Built to replace bloated Electron MQTT clients with a calm, keyboard-first, memory-bounded Rust desktop client — ~8–12 MB installed, zero default disk bloat, and 60 fps under high-rate telemetry.*

</div>

---

![Mote Desktop UI — Dark, Light & Command Palette](docs/images/mqtt-ui-desktop.png)

## Why Mote vs MQTTX 1.13.0

Mote was engineered after measuring real daily pain points with Electron-based MQTTX 1.13.0 on Ubuntu GNOME Wayland against factory & IoT brokers (SmartRack, Mosquitto, CNC/PLC telemetry):

| Dimension | MQTTX 1.13.0 *(Observed)* | Mote *(Rust + Tauri v2 + Svelte 5)* |
| --- | --- | --- |
| **Install Footprint** | **344 MB** unpacked Electron + Chromium | **~8–12 MB** `.deb` (~12–18 MB unpacked via system WebKitGTK 4.1) |
| **Idle RAM (1 Broker)** | **260–420 MB** RSS | **35–55 MB** RSS |
| **Default Disk Growth** | **432 MB+** unindexed SQLite bloat | **0 B** default (bounded in-memory ring: `2,000` msgs / `32 MB` cap) |
| **Optional History DB** | Unbounded, full-table scans | **Opt-in** per-broker WAL SQLite (`auto_vacuum=INCREMENTAL`, composite index `(broker_id, topic, ts_ms DESC)`, `zstd` payloads `> 1 KB`) |
| **High-Rate Telemetry** | UI freezes around ~500 msg/s | **60 fps** IPC frame coalescing + **Pause/Freeze** without disconnect |
| **Topic Navigation** | Flat chat-style message list | **Dual View:** Live hierarchical **Topic Tree** + chronological **Stream** |
| **Debugging Workflow** | Manual copy into external diff/chart tools | Built-in **Payload / Diff / Chart (Sparkline) / Hex** inspector |
| **Security Posture** | `nodeIntegration: true` + `vm2` JS eval + plaintext SQLite creds | **Zero Node / zero `eval`** · Tauri v2 strict capability ACLs · **GNOME Keyring** (`secret-service`) · `rustls` TLS/mTLS |

---

## Key Features

- **Dual View — Live Topic Tree & Timeline Stream:** Switch seamlessly between a hierarchical **Topic Tree** (`Ctrl+1`) with live `msg/s` EMA rates, subtle 400 ms emerald update dots, and retained badges, or a chronological **Timeline Stream** (`Ctrl+2`) showing inbound/outbound ordering. Protected against rogue UUID topic storms via a 10,000-node cap, 2,000-sibling `<overflow>` bucketing, and stale non-retained LRU eviction.
- **Full-Width Smart Inspector (`Payload` · `Diff` · `Chart` · `Hex`):**
  - **Payload:** Auto-detects JSON (syntax-highlighted, pretty-printed), UTF-8 text, and binary payloads (auto-routing NUL/non-UTF-8 frames straight to Hex without parser errors).
  - **Diff:** Structural JSON diff against the previous message on the same topic, complete with inline numeric deltas (e.g., `+0.4`, `+23.5`).
  - **Chart:** Zero-config full-width SVG sparkline over the last 60 numeric samples with live `min` / `avg` / `max` / `latest` stats.
  - **Hex:** Byte-level Hex + ASCII dump for binary telemetry, Protobuf/CBOR frames, or trailing control characters.
- **1-Click Replay & Publish Presets with Safe Macros:** Press `Ctrl+R` (`Resend`) on any message to load its topic, QoS, retain flag, and payload (UTF-8 or Hex) directly into the collapsible Quick Publish bar. Save reusable per-broker presets with pure-Rust template macros (zero `eval`):
  - `{{now}}` / `{{iso_now}}` — RFC 3339 UTC timestamp
  - `{{timestamp}}` — Unix epoch milliseconds
  - `{{uuid}}` — Random UUID v4
  - `{{rand(a,b)}}` — Bounded random integer or float
  - `{{seq}}` — Monotonic sequence counter (non-mutating during live preview)
- **Pause / Freeze Without Disconnect:** Press `Space` (or `Ctrl+Shift+Space`) to freeze the Tree, Stream, and Inspector on an immutable snapshot while the underlying `rumqttc` connection stays alive (`PINGREQ`/`PINGRESP` uninterrupted) and displays the live buffered delta (`+N`).
- **Instant Multi-Mode Filtering:** Filter live topics and payloads via plain substring, MQTT wildcards (`+`, `#`), regular expressions (`/pattern/i`), or JSONPath predicates (`$.temp > 40`, `$.status == "error"`, `$.door_closed == false`).
- **`Ctrl+K` Command Palette:** Monochrome Raycast-style palette to jump directly to topics, switch brokers, toggle Pause / Privacy / Theme, or load publish presets without touching the mouse.
- **PROD Publish Guard & Read-Only Mode:** Brokers tagged `PROD` enforce an explicit confirmation prompt in both the UI and the Rust backend before any publish or `Clear Retained` action — preventing accidental writes to live factory systems.
- **Screen-Share Privacy Mode (`Ctrl+Shift+P`):** Instantly masks broker hosts/IPs, hover tooltips, credentials, and sensitive JSON fields (`password`, `token`, `secret`, `api_key`, etc.) for safe demos and screenshots.
- **1-Click MQTTX Import:** Import existing MQTTX JSON exports (such as `~/.local/share/mqttx-connections-backup.json`) including connections, subscriptions, Last Will (LWT), and TLS paths — migrating plaintext passwords straight into the OS keyring (`secret-service`) and never writing them to disk.
- **Full MQTT v3.1.1 & v5.0 Support:** Connects over `mqtt://`, `mqtts://`, `ws://`, and `wss://` with custom CA / mTLS client certificates, SHA-256 certificate pinning, MQTT v5 subscription flags (`No Local`, `Retain As Published`, `Retain Handling`), and v5 metadata (`Content Type`, `Response Topic`, `Message Expiry`, `Correlation Data`, `User Properties`).

---

## Keyboard Shortcuts

All shortcuts are chosen to avoid Ubuntu GNOME Shell bindings (`Super+*`, `Ctrl+Alt+*`) and intercept WebKitGTK's default reload (`Ctrl+R`) and print (`Ctrl+P`) handlers cleanly.

| Action | Shortcut |
| --- | --- |
| Open Command Palette | `Ctrl + K` |
| Pause / Resume Live Updates (No Disconnect) | `Space` *(when not typing)* or `Ctrl + Shift + Space` |
| Switch to Topic Tree / Timeline Stream | `Ctrl + 1` / `Ctrl + 2` |
| Focus Topic & Payload Filter | `/` or `Ctrl + L` |
| Switch Broker (by order) | `Alt + 1` … `Alt + 9` |
| Edit & Resend Selected Message (Replay) | `Ctrl + R` |
| Toggle / Focus Quick Publish Bar | `Ctrl + P` |
| Publish Message | `Ctrl + Enter` |
| Format JSON Payload (Template-Safe) | `Ctrl + Shift + F` |
| Toggle Screen-Share Privacy Mode | `Ctrl + Shift + P` |
| Toggle Dark / Light Theme | `Ctrl + Shift + L` |
| Close Modal / Clear Filter | `Esc` |

---

## Design System & Visual Spec

Mote uses Ubuntu's native `Ubuntu Sans` and `Ubuntu Sans Mono` typefaces (zero external CDNs), true neutral charcoal/paper surfaces, 1 px hairlines, and restrained semantic accents (muted emerald `#22C55E` for live dots; muted red `#EF4444` strictly for `PROD` confirmations and destructive actions).

![Mote Design System & Benchmark](docs/images/mqtt-ui-system.png)

The editable FigCraft source file is included in [`docs/design/mqtt-client-design.figcraft`](docs/design/mqtt-client-design.figcraft).

---

## Project Structure

Mote follows a **"Thick Rust Engine, Thin Reactive Viewport"** architecture — all MQTT networking, buffering, filtering, diffing, storage, and security checks live in pure Rust crates with zero GUI dependencies. See [`docs/architecture.md`](docs/architecture.md) for the full systems design.

```text
mote/
├── Cargo.toml                    # Rust workspace manifest
├── crates/
│   ├── mote-core/                # Pure Rust MQTT engine (zero Tauri/GUI deps)
│   │   └── src/
│   │       ├── types.rs          # Shared domain models & UiFrame IPC contract
│   │       ├── ring.rs           # Dual-bounded MessageRing (count + bytes) & Pause snapshot
│   │       ├── tree.rs           # Bounded TopicTree (10k cap, overflow, LRU, 60-pt sparklines)
│   │       ├── filter.rs         # Substring, MQTT wildcard (+/#), Regex & JSONPath filter
│   │       ├── diff.rs           # UTF-8/Binary sniffer, Hex dump, JSON diff + numeric deltas
│   │       ├── macros.rs         # Declarative template macros ({{now}}, {{uuid}}, {{rand}}, {{seq}})
│   │       └── client.rs         # Tokio MqttBrokerActor (rumqttc v3.1.1/v5, TLS/mTLS, PROD guard)
│   └── mote-storage/             # Persistence, OS keyring & migration (zero GUI deps)
│       └── src/
│           ├── config_store.rs   # Atomic JSON persistence (0600) in ~/.config/mote/
│           ├── secrets.rs        # OS Keyring (secret-service) + Zeroizing<String>
│           ├── history_db.rs     # Opt-in WAL SQLite (auto_vacuum=INCREMENTAL, zstd, indexes)
│           └── mqttx_import.rs   # 1-click MQTTX JSON importer -> OS keyring migration
├── src-tauri/                    # Thin Tauri v2 shell (ACLs, CSP, 60 Hz Channel coalescer)
│   ├── tauri.conf.json           # Window config, Linux-safe CSP, deb/AppImage targets
│   ├── capabilities/default.json # Minimal ACLs (core:default + dialog:allow-open only)
│   ├── icons/                    # Application icons
│   └── src/                      # main.rs (Wayland/NVIDIA guard), state.rs, commands.rs, lib.rs
├── src/                          # Svelte 5 + Vite 6 + TypeScript reactive viewport
│   ├── lib/                      # types.ts, bridge.ts (Tauri v2 IPC + Channel), format.ts
│   └── components/               # Sidebar, TopicTreeNode, Inspector, PublishBar, CommandPalette, Modals
├── docs/
│   ├── architecture.md           # Detailed systems & storage architecture reference
│   ├── design/                   # Editable FigCraft design source
│   └── images/                   # UI & design system screenshots
└── .github/workflows/build.yml   # Ubuntu 24.04 CI tests + .deb package build
```

---

## Development & Building from Source

### Prerequisites (Ubuntu 24.04+)

- **Rust** (stable toolchain via [rustup](https://rustup.rs/))
- **Node.js 20+** & `npm`
- **Tauri v2 Linux system libraries:**

```bash
sudo apt update && sudo apt install -y \
  libwebkit2gtk-4.1-dev \
  libsoup-3.0-dev \
  librsvg2-dev \
  patchelf \
  libssl-dev
```

### Build & Test Commands

```bash
# 1. Install frontend dependencies
npm install

# 2. Run Rust engine & storage unit tests
cargo test

# 3. Run frontend unit tests (Vitest) & production build
npm run test
npm run build

# 4. Run in development mode (hot-reloading Svelte 5 + Tauri v2)
npx tauri dev

# 5. Build native Linux bundles (.deb / AppImage)
npx tauri build
```

> **Headless / CI environments (without WebKitGTK):** Run `cargo test --workspace --exclude mote-tauri` to execute the full Rust engine (`mote-core`) and storage (`mote-storage`) test suites without system GTK/WebKit headers.

---

## Contributing

Contributions, bug reports, and protocol/UX improvements are welcome — see [CONTRIBUTING.md](CONTRIBUTING.md) for local workflow and anti-bloat guidelines.

## License

MIT © [deenqtt](https://github.com/deenqtt) — see [LICENSE](LICENSE).
