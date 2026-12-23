# Contributing to Mote

Contributions, bug reports, protocol improvements, and UX refinements are welcome!

## Prerequisites (Ubuntu 24.04+)

- **Rust** stable toolchain (`rustup`)
- **Node.js 22+** and `npm`
- **Tauri v2 & Keyring Linux dependencies** (required only for building/checking on Linux):

```bash
sudo apt update && sudo apt install -y \
  libwebkit2gtk-4.1-dev \
  libsoup-3.0-dev \
  libjavascriptcoregtk-4.1-dev \
  librsvg2-dev \
  patchelf \
  libssl-dev \
  libdbus-1-dev \
  pkg-config
```

## Local Development Workflow

```bash
# 1. Clone and install frontend dependencies
git clone https://github.com/deenqtt/mote.git
cd mote
npm install

# 2. Run Rust clippy (-D warnings) and engine/storage tests (works even without WebKitGTK headers)
cargo clippy --workspace --exclude mote-tauri --all-targets -- -D warnings
cargo test --workspace --exclude mote-tauri

# 3. Run frontend security audit, typecheck, tests & production build
npm audit --audit-level=moderate
npm run check
npm run test
npm run build

# 4. Run full desktop dev build (requires WebKitGTK system libs)
npx tauri dev
```

To build a release `.deb` or AppImage bundle locally:

```bash
npx tauri build
```

## Architecture & Anti-Bloat Guidelines

Mote exists to stay fast, small, calm, and secure. Please follow these rules when opening a Pull Request:

1. **Keep pure logic out of Tauri/UI:**
   - Core MQTT networking, ring buffering, topic-tree capping, filtering, diffing, and macro expansion belong in `crates/mote-core` (zero GUI/Tauri imports).
   - Persistence, keyring integration, SQLite history, and importers belong in `crates/mote-storage` (zero GUI/Tauri imports).
2. **Respect the anti-bloat budget:**
   - Do **not** introduce heavy editors (e.g., Monaco), heavy UI component frameworks, external CDN fonts, or arbitrary JS scripting engines (`vm2` / `eval`).
   - Keep the production frontend bundle lean (`< 120 KB` gzipped) using native `Ubuntu Sans` / `Ubuntu Sans Mono` typography.
3. **Preserve memory & disk bounds:**
   - All live message structures must remain bounded (count + byte caps in `MessageRing`, node/fanout/inline-payload caps in `TopicTree`).
   - Disk history must remain **opt-in** per broker, using `PRAGMA auto_vacuum = INCREMENTAL` before `CREATE TABLE`, WAL mode, and indexed retention pruning.
4. **Never compromise security or production safety:**
   - Never write raw broker passwords or private keys to `~/.config/mote/*.json`; store secrets via `SecretStore` (OS keyring) wrapped in `Zeroizing<String>`.
   - Keep `src-tauri/capabilities/default.json` minimal (no `shell`, no unrestricted `fs`).
   - Any action that publishes or clears retained messages on `PROD` brokers must enforce explicit confirmation in both UI and Rust backend.
5. **Test before submitting:**
   - Ensure `cargo test --workspace --exclude mote-tauri`, `npm run test`, and `npm run build` pass with zero errors and clean compiler output.
   - Update [`docs/architecture.md`](docs/architecture.md) or [`README.md`](README.md) when adding IPC commands, shortcuts, or storage schema changes.
