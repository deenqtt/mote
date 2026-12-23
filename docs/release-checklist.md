# Mote Release Verification Checklist

Use this repeatable checklist before tagging any release (`v0.x.y`). No claim in `README.md` or release notes may exceed what has been verified below.

---

## 1. Version & Metadata Alignment

- [ ] Bump version consistently across all manifests:
  - [ ] `Cargo.toml` (`[workspace.package].version`)
  - [ ] `package.json` (`"version"`)
  - [ ] `src-tauri/tauri.conf.json` (`"version"`)
  - [ ] `Cargo.lock` updated cleanly (`cargo check --workspace --exclude mote-tauri`)
- [ ] Update [`../CHANGELOG.md`](../CHANGELOG.md): move `[Unreleased]` entries under `[vX.Y.Z] — YYYY-MM-DD`.
- [ ] Confirm `README.md` only advertises platforms and features verified for this release (no unverified platform claims).

---

## 2. Automated Quality Gates (Zero Errors, Zero Warnings)

Run from repository root:

- [ ] **Rust Engine & Lifecycle Integration Tests:**
  ```bash
  cargo test -p mote-core
  cargo clippy -p mote-core --all-targets -- -D warnings
  ```
- [ ] **Rust Storage, History & Keyring Tests:**
  ```bash
  cargo test -p mote-storage
  cargo clippy -p mote-storage --all-targets -- -D warnings
  ```
- [ ] **Tauri Shell Check (with Linux WebKitGTK headers installed):**
  ```bash
  cargo check --manifest-path src-tauri/Cargo.toml
  cargo clippy --manifest-path src-tauri/Cargo.toml --all-targets -- -D warnings
  ```
- [ ] **Frontend Unit Tests, Typecheck & Bundle Budget:**
  ```bash
  npm ci
  npm run test
  npm run check
  npm run build
  ```
  - [ ] Confirm total gzipped frontend bundle stays well below the `< 120 KiB` budget.

---

## 3. Protocol, Safety & Reliability Smoke Matrix

- [ ] **Real Mosquitto Loopback Harness:**
  ```bash
  bash benchmarks/run_throughput_bench.sh
  ```
- [ ] **Connection Lifecycle:** Verified connect, graceful `DISCONNECT` flush, broker restart reconnect without duplicate subscriptions, and fatal stop on auth/TLS rejection.
- [ ] **Safety Guards:** Verified `read_only = true` blocks publish & clear retained; `PROD` requires explicit confirmation modal; `Clear Retained` requires confirmation on all brokers.
- [ ] **Storage & Privacy:**
  - [ ] Default mode (`persist_history = false`) writes `0 B` of message data to disk.
  - [ ] Opt-in SQLite history search, pagination, JSONL export (with Privacy Mode masking), and `prune_and_vacuum` disk reclamation verified.
  - [ ] Corrupt SQLite DB surfaces `history_error` visibly without panicking.
  - [ ] Ephemeral keyring fallback displays visible session-only notice (no silent plaintext write).
- [ ] **MQTT §4.7.2 Wildcards:** Verified `#` and `+` do not match `$SYS/...` unless explicitly prefixed with `$SYS/`.

---

## 4. Security & Binary Hygiene Audit (Linux `x86_64`)

Run against the built release binary (`target/release/mote` or unpacked `.deb` `/usr/bin/mote`):

- [ ] **ELF Hardening:**
  ```bash
  file /usr/bin/mote
  readelf -h /usr/bin/mote | grep Type          # Expect: DYN (PIE)
  readelf -lW /usr/bin/mote | grep -E 'GNU_RELRO|GNU_STACK' # Expect: RELRO + RW (NX)
  readelf -d /usr/bin/mote | grep BIND_NOW      # Expect: Full RELRO
  ```
- [ ] **Zero Electron / Sandbox Bloat Strings:**
  ```bash
  strings -a /usr/bin/mote | grep -E 'nodeIntegration|vm2|node_modules' || echo "CLEAN"
  ```
- [ ] **Capability ACL & CSP Review:**
  - [ ] `src-tauri/capabilities/default.json` contains no `shell`, `process`, `http`, or arbitrary `fs` permissions.
  - [ ] `src-tauri/tauri.conf.json` CSP locks `default-src 'self'; script-src 'self'`.
- [ ] **Secret Hygiene:** Confirm `~/.config/mote/brokers.json` has mode `0600` and contains zero raw passwords.

---

## 5. Reproducible Runtime Benchmark Sanity Check

- [ ] Run at least 3 cold-start trials under isolated `Xvfb` (never touching user's desktop or `~/.config/mote`):
  ```bash
  python3 benchmarks/run_runtime_bench.py \
    --label "mote-vX.Y.Z" \
    --binary target/release/mote \
    --trials 3 \
    --verbose
  ```
- [ ] Verify process count (`3` under Xvfb), liveness at `t+20s`, no crash/panic in `stderr`, and no major PSS or startup regression vs [`../benchmarks/results/2026-12-22-ubuntu2404.csv`](../benchmarks/results/2026-12-22-ubuntu2404.csv).
- [ ] If benchmark numbers changed materially, archive the new dated CSV under `benchmarks/results/` and update `benchmarks/results/summary.md` and `README.md`.

---

## 6. Packaging, Clean Install & Upgrade Verification

### Supported Target Platforms
| Platform | Status | CI Artifact | Signing / Notarization |
| --- | :---: | --- | --- |
| **Ubuntu 24.04+ (`x86_64`)** | **Official** | `.deb` (`.AppImage` optional) | SHA-256 checksums published with release |
| **Windows / macOS** | *Not yet officially supported* | Pending CI runner & installer verification | macOS Developer ID signing + notarization and Windows Authenticode required before declaring official support |

### Clean-Install & Upgrade Checks (Ubuntu 24.04 Container/VM without Rust/Node Toolchain)
- [ ] Build `.deb` via CI (`.github/workflows/build.yml`) or `npx @tauri-apps/cli build --bundles deb`.
- [ ] Inspect package metadata (`dpkg-deb -I Mote_X.Y.Z_amd64.deb`) and verify minimal dependencies (`libwebkit2gtk-4.1-0`, `libgtk-3-0`).
- [ ] Install cleanly (`sudo apt install ./Mote_X.Y.Z_amd64.deb`), launch `mote`, confirm UI renders without blank screen (Wayland + X11) and first-run onboarding works.
- [ ] Upgrade over previous `.deb` version (`sudo apt install ./Mote_X.Y.Z_amd64.deb`), confirming existing `~/.config/mote/*.json` profiles, OS keyring secrets, and opt-in SQLite history load cleanly.
- [ ] Uninstall cleanly (`sudo apt remove mote`) and confirm user data under `~/.config/mote/` is not unexpectedly destroyed.

---

## 7. Tag & Publish

- [ ] Verify `git status` is completely clean and CI is green on `main`.
- [ ] Generate SHA-256 checksums for all release artifacts (`sha256sum Mote_*.deb > SHA256SUMS.txt`).
- [ ] Create annotated tag (`git tag -a vX.Y.Z -m "Mote vX.Y.Z"`), push tag, and attach `.deb` + `SHA256SUMS.txt` + `CHANGELOG.md` notes to the GitHub Release.
