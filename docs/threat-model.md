# Mote Security & Safety Threat Model

**Scope:** Mote desktop client (`mote-core`, `mote-storage`, `src-tauri`, and Svelte 5 frontend `src/`) on Linux (Ubuntu 24.04+ primary target) and Tauri v2 desktop builds.  
**Last Updated:** 2026-12-23

---

## 1. Security Objectives & Assets

Mote connects engineers directly to live IoT, factory, and industrial MQTT brokers (including production equipment). Its primary assets to protect are:

1. **Broker Credentials & Private Keys:** Broker passwords/tokens and mTLS client key paths.
2. **Host OS Integrity:** Preventing malicious or malformed MQTT payloads from achieving code execution, arbitrary file read/write, or network pivoting from the desktop UI.
3. **Production Physical/Operational Safety:** Preventing accidental publishes or `Clear Retained` commands from disrupting live production brokers.
4. **Confidentiality During Screen-Sharing & Exports:** Preventing accidental disclosure of broker hostnames, IPs, and sensitive JSON fields during demos, screenshots, or JSONL exports.

---

## 2. Trust Boundaries

```text
[Untrusted MQTT Broker & Payloads]
        │  (TCP / TLS / WS via rumqttc + rustls)
        ▼
[Trusted Rust Core: mote-core + mote-storage + src-tauri]
  • Owns sockets, TLS, OS keyring secrets, PROD guards, SQLite, 0600 config
        │  (Typed Tauri v2 IPC + <=60 Hz Channel<UiFrame>, zero secrets sent)
        ▼
[Semi-Trusted WebView: WebKitGTK 4.1 + Svelte 5]
  • Strict CSP, minimal capability ACL, zero Node.js, zero eval/vm2
```

- **Untrusted:** Remote MQTT brokers, inbound topics, binary/JSON payloads, MQTT v5 properties, and imported MQTTX JSON backup files.
- **Semi-Trusted:** The WebView renderer process (`WebKitWebProcess`). Treated as defense-in-depth: even if a rendering bug or XSS occurred in the UI, it must not have raw shell/filesystem access, must not hold plaintext credentials, and must not bypass Rust `read_only` or `PROD` guards.
- **Trusted:** The local user's OS account, local kernel, OS keyring daemon (`secret-service`), and compiled Rust backend (`mote`).

---

## 3. Threat Analysis & Implemented Mitigations

### 3.1 Credential Storage & Leakage
- **Threat:** Plaintext passwords written to `~/.config/mote/brokers.json`, exposed via world-readable file permissions, leaked in logs/errors, or retained in JS heap memory.
- **Mitigations:**
  - `BrokerConfig` stores only an opaque `secret_ref` key (e.g., `broker:<id>:password`), never raw passwords.
  - `ConfigStore` (`crates/mote-storage/src/config_store.rs`) writes JSON files atomically (`temp file + fsync + rename`) with Unix mode **`0600`** inside a private config directory.
  - `SecretStore` (`crates/mote-storage/src/secrets.rs`) uses the OS credential store (`keyring` crate: Linux `secret-service`/GNOME Keyring, macOS Keychain, Windows Credential Manager) and returns secrets wrapped in `zeroize::Zeroizing<String>`.
  - **Ephemeral Fallback Visibility:** If no OS keyring daemon is available (e.g., headless sessions or minimal WMs without D-Bus Secret Service), `SecretStore::os_keyring_or_memory()` falls back to a session-only zeroized `MemorySecretStore` (never plaintext disk!) and sets `is_ephemeral() == true`, surfaced visibly in the UI so users know secrets are not persisted across restarts.
  - **Import Safety:** `mqttx_import.rs` strips passwords from imported MQTTX JSON backups and routes them directly into `SecretStore`; `tracing` logs across `client.rs` and `state.rs` are audited to omit passwords, tokens, and raw payloads.
  - **WebView Isolation:** Passwords are retrieved in Rust inside `connect_broker` and passed directly to `MqttBrokerActor`; they are never sent back to the frontend in `list_brokers()` or `UiFrame`.

### 3.2 Transport Security (TLS, mTLS, Certificate Pinning & Downgrade Prevention)
- **Threat:** MITM interception, expired/forged broker certificates, silent TLS verification bypass, or infinite credential-guessing loops.
- **Mitigations:**
  - Uses memory-safe `rustls` (TLS 1.2/1.3, `ring` crypto provider) with OS native root CAs (`rustls-native-certs`) plus optional per-broker custom PEM CA bundle (`ca_cert_path`).
  - Supports **mTLS** (`client_cert_path` + `client_key_path`); rejects half-configured mTLS (cert without key or vice versa) with an explicit `MoteError::TlsConfig`.
  - Supports **SHA-256 leaf certificate pinning** (`pinned_cert_sha256` via `PinnedSha256CertVerifier`), comparing the DER SHA-256 digest in constant-length byte array form.
  - **No Silent Insecure Fallback:** `allow_insecure_tls` defaults to `false` and must be explicitly enabled per broker (e.g., for isolated lab/factory brokers with self-signed certs).
  - **Fatal TLS & Auth Error Handling:** `is_fatal_connection_error()` classifies TLS validation failures (`InvalidCertificate`, `CertificateExpired`, `UnknownIssuer`, `BadSignature`, `NotValidForName`) and MQTT auth rejections (`BadUserNameOrPassword` / `0x04`, `NotAuthorized` / `0x05`, `Banned`) as terminal — immediately halting reconnect retries and reporting `ConnectionStatus::Error` instead of hammering the broker.

### 3.3 WebView Sandbox, Tauri v2 Capability ACLs, CSP & Binary Hardening
- **Threat:** Malicious MQTT payload triggers XSS or WebView exploit to run OS commands, read `~/.ssh/`, or exfiltrate telemetry over HTTP.
- **Mitigations:**
  - **No Node.js / No `vm2` / No `eval`:** Zero JavaScript scripting sandbox. Template macros (`{{now}}`, `{{uuid}}`, `{{rand(a,b)}}`, `{{seq}}`) are evaluated by a pure-Rust parser (`crates/mote-core/src/macros.rs`).
  - **Minimal Tauri v2 Capability ACL (`src-tauri/capabilities/default.json`):** Grants only `core:default` and `dialog:allow-open`. Explicitly omits `shell`, `process`, `http`, and arbitrary `fs` plugins. *(Note: `import_mqttx_json` accepts JSON content read via browser file input, requiring zero raw FS plugin access.)*
  - **Strict Linux CSP (`src-tauri/tauri.conf.json`):**
    ```text
    default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src ipc: http://ipc.localhost https://ipc.localhost;
    ```
    Blocks remote scripts, external fetches, and WebSocket egress from the WebView.
  - **Binary Hardening (Verified on Linux `x86_64`):** Stripped PIE executable, Full RELRO (`GNU_RELRO` + `BIND_NOW`), non-executable stack (`GNU_STACK RW`), and **zero SUID root helpers** (unlike Electron's SUID `chrome-sandbox`).
  - **Binary-Safe Payload Rendering:** `diff.rs` detects invalid UTF-8, NUL bytes, and high control-byte ratios, routing binary payloads directly to safe Hex/ASCII rendering; JSON highlighting escapes HTML entities (`escapeHtml`, verified by Vitest).

### 3.4 Operational Safety Guards (`PROD` Publish Guard, `Read-Only` & `Clear Retained`)
- **Threat:** Operator publishes test data or clears a critical retained message on a live production broker due to wrong active tab/profile or accidental `Ctrl+Enter`.
- **Mitigations (Defense-in-Depth — UI AND Rust Backend):**
  - **Rust Backend Enforcement (`crates/mote-core/src/client.rs`):**
    - `validate_publish_guard`: Immediately rejects any publish if `config.read_only == true` (`MoteError::ReadOnlyBlocked`). Rejects any publish on `BrokerEnvironment::Prod` unless `req.confirm_prod == true` (`MoteError::ProdConfirmationRequired`). Rejects empty-payload retained clears (`retain == true && payload.is_empty()`) unless `confirm_prod == true`, **even on non-PROD brokers**.
    - `validate_clear_retained_guard`: Blocks `read_only` brokers and requires `confirm_prod == true` on **all** brokers (PROD and non-PROD) before transmitting an empty retained publish.
  - **Frontend Confirmation Flow (`src/App.svelte`, `src/components/Modals.svelte`):**
    - Publishing to a `PROD` broker opens an explicit red confirmation modal displaying broker name, topic, QoS/retain flags, and payload preview before setting `confirmProd: true`.
    - `Clear Retained` always opens a confirmation modal (red high-severity warning on `PROD`, calm confirmation on `Dev`/`Staging`) before passing `confirmProd: true`.
  - **MQTTX Import Caveat:** Because MQTTX exports have no environment tag, imported brokers default to `Dev`. Operators **must** tag production profiles as `PROD` (or `read_only`) immediately after import.

### 3.5 Denial-of-Service / Resource Exhaustion by Malicious or Buggy Brokers
- **Threat:** Rogue IoT device publishes 50,000 random UUID topics or multi-megabyte payloads to OOM the workstation or freeze the UI.
- **Mitigations:**
  - `MessageRing` enforces simultaneous caps of `2,000` messages AND `32 MiB` payload bytes per broker; a single payload larger than `32 MiB` is rejected/counted as evicted without wiping existing valid ring entries.
  - `TopicTree` enforces `10,000` global nodes (with stale non-retained LRU eviction), `2,000` direct children per parent (`<overflow>` bucket), and a `64 KiB` inline payload cap per node.
  - 60 Hz frame coalescing caps WebView updates regardless of broker packet rate, and backpressure drops are counted explicitly via `BrokerHandle::dropped_inbound()`.
  - Opt-in SQLite `HistoryDb` runs on a dedicated non-blocking background writer thread with bounded queue, `16 MiB` WAL size limit, `zstd` compression (`> 1 KiB`), and automatic retention pruning + `incremental_vacuum` + `wal_checkpoint(TRUNCATE)`. Corrupt database files return `StorageError::Sqlite` cleanly without panicking and surface `history_error` to the UI.

### 3.6 Screen-Share Privacy Mode Scope & Limits
- **What Privacy Mode (`Ctrl+Shift+P`) DOES protect:**
  - Masks broker `host:port` to `•••.•••.•••.•••:••••` across sidebar, tooltips, and dialogs (`maskHost`).
  - Recursively masks sensitive JSON keys (`password`, `passwd`, `secret`, `token`, `api_key`, `apikey`, `authorization`, `auth`, `credential`, `private_key`, `last_badge`, etc.) in Payload view, Diff view, and SQLite JSONL exports (`export_jsonl(..., mask_sensitive = true)`).
  - Masks IPv4 addresses in plain-text payload previews.
- **What Privacy Mode does NOT protect (Explicit Limits):**
  - Arbitrary sensitive data embedded inside **topic paths** (e.g., `customer/<real-name>/serial`) or **non-standard JSON key names** not matching the sensitive-key allowlist.
  - Raw **Hex tab** byte dumps of non-JSON binary frames.
  - Process memory inspection by another local process with the same UID or `root`.

---

## 4. Explicit Non-Goals

Mote explicitly does **not** attempt to defend against:
1. **Compromised Local OS / Root Attacker:** If an attacker has root or same-UID code execution on the workstation, they can already query the unlocked user keyring or attach to process memory.
2. **End-to-End Application-Layer Payload Encryption:** Mote secures the transport layer via TLS/mTLS; encrypting MQTT payloads themselves against a compromised broker is out of scope.
3. **Sandboxed Execution of Untrusted User/Remote Scripts:** Mote intentionally excludes JS/Python/Lua script execution to eliminate the `vm2` / RCE attack class entirely.
4. **Remote Multi-User Access Control:** Mote is a single-user local desktop engineering client, not a multi-tenant web server.
