# Security Policy

## Supported Versions

Only the latest minor release (`0.2.x`) receives security fixes.

## Security Architecture Summary

Mote is designed with a minimal native trust boundary:

- **Zero Node.js runtime / zero `eval` / zero `vm2`:** Pure Rust networking (`rumqttc` + `rustls`), pure Rust declarative publish macros, and a locked-down Tauri v2 WebView (`default-src 'self'`).
- **Minimal Tauri v2 Capabilities:** Only `core:default` and `dialog:allow-open` are granted in [`src-tauri/capabilities/default.json`](src-tauri/capabilities/default.json) — no shell execution and no arbitrary filesystem access from the UI.
- **OS-Native Credential Storage:** Broker passwords are stored in GNOME Keyring / Secret Service (Linux), Keychain (macOS), or Credential Manager (Windows) via `keyring`, wrapped in `zeroize::Zeroizing<String>` in memory. Config files use atomic writes with `0600` permissions on Unix and never persist raw passwords.
- **Transport Safety:** TLS 1.2/1.3 via memory-safe `rustls`, strict certificate verification by default (`allow_insecure_tls = false`), optional custom CA / mTLS / SHA-256 certificate pinning.
- **Operational Safety:** Backend-enforced `PROD` publish guard, `read_only` broker mode, and strict `Clear Retained` confirmation on all brokers.

For the full engineering threat model and known security boundaries, see [`docs/threat-model.md`](docs/threat-model.md).

## Verifying Official Release Binaries

Every official release on [GitHub Releases](https://github.com/deenqtt/mote/releases) is built directly by GitHub Actions from this repository and includes:

1. **SHA-256 checksums (`SHA256SUMS.txt`):**
   ```bash
   # Linux
   sha256sum -c SHA256SUMS.txt --ignore-missing

   # macOS
   shasum -a 256 -c SHA256SUMS.txt --ignore-missing
   ```
   On Windows (PowerShell):
   ```powershell
   Get-FileHash .\Mote_*_x64-setup.exe -Algorithm SHA256
   ```

2. **GitHub Build Provenance Attestation (SLSA):**
   ```bash
   gh attestation verify ./Mote_* --repo deenqtt/mote
   ```

### Honest Note on Unsigned Windows & macOS Installers

Official releases are currently **not** signed with a paid Apple Developer ID or Windows EV Code Signing certificate:

- **Windows SmartScreen** may show *"Windows protected your PC"* — verify the SHA-256 checksum and/or `gh attestation verify` above, then click **More info → Run anyway**.
- **macOS Gatekeeper** may warn that the app cannot be verified — verify the SHA-256 / attestation above, then open via **Right-click → Open** (or `xattr -cr /Applications/Mote.app`).

## Reporting a Vulnerability

Please **do not** open a public GitHub issue for security vulnerabilities.

Instead, report vulnerabilities privately via **GitHub Security Advisories** ("Report a vulnerability" in the Security tab of `deenqtt/mote`) or email `dedenh842@gmail.com` with:

- Affected version and OS/architecture
- Steps to reproduce or proof of concept
- Expected impact

We aim to acknowledge reports within **72 hours** and coordinate a fix before public disclosure.
