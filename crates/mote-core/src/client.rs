use crate::diff::build_message_record;
use crate::macros::{expand, parse_hex_payload};
use crate::types::{
    BrokerConfig, BrokerEnvironment, ConnectionStatus, MessageRecord, MqttV5Meta, MqttVersion,
    ProtocolScheme, PublishRequest, SubscriptionSpec,
};
use crate::{MoteError, Result};
use base64::Engine as _;
use chrono::Utc;
use rumqttc::tokio_rustls::rustls;
use rumqttc::tokio_rustls::rustls::client::danger::{
    HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier,
};
use rumqttc::tokio_rustls::rustls::pki_types::{
    CertificateDer, PrivateKeyDer, PrivatePkcs1KeyDer, PrivatePkcs8KeyDer, PrivateSec1KeyDer,
    ServerName, UnixTime,
};
use rumqttc::tokio_rustls::rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, Error as RustlsError, RootCertStore,
    SignatureScheme,
};
use rumqttc::{TlsConfiguration, Transport};
use sha2::{Digest, Sha256};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tracing::{debug, info, warn};
use zeroize::Zeroizing;

/// Default maximum incoming/outgoing MQTT packet size (4 MB).
pub const DEFAULT_MAX_PACKET_SIZE: usize = 4 * 1024 * 1024;
/// Default control command channel capacity.
pub const DEFAULT_COMMAND_CHANNEL_CAP: usize = 256;
/// Default `rumqttc` internal request queue capacity.
const RUMQTTC_REQUEST_CAP: usize = 1024;

/// Commands sent from the UI/supervisor into an `MqttBrokerActor`.
#[derive(Debug)]
pub enum BrokerCommand {
    Connect {
        password: Option<Zeroizing<String>>,
    },
    Disconnect,
    Subscribe {
        spec: SubscriptionSpec,
        reply: Option<oneshot::Sender<Result<()>>>,
    },
    Unsubscribe {
        topic: String,
        reply: Option<oneshot::Sender<Result<()>>>,
    },
    Publish {
        request: PublishRequest,
        reply: Option<oneshot::Sender<Result<MessageRecord>>>,
    },
    ClearRetained {
        topic: String,
        confirm_prod: bool,
        reply: Option<oneshot::Sender<Result<MessageRecord>>>,
    },
    UpdateConfig {
        config: Box<BrokerConfig>,
    },
    Shutdown,
}

/// Events emitted by an `MqttBrokerActor` to the supervisor / 60 Hz UI coalescer.
#[derive(Debug, Clone)]
pub enum BrokerEvent {
    StatusChanged {
        broker_id: String,
        status: ConnectionStatus,
        detail: Option<String>,
    },
    MessageReceived(MessageRecord),
    MessagePublished(MessageRecord),
}

/// Maximum relative jitter applied to reconnect delays (±20%).
const BACKOFF_JITTER: f64 = 0.2;
/// Maximum time spent flushing a graceful MQTT `DISCONNECT` before dropping the socket.
const GRACEFUL_DISCONNECT_TIMEOUT: Duration = Duration::from_millis(250);

/// Exponential reconnect backoff with ±20% jitter (`~500ms -> ~1s -> ~2s -> ... -> ~30s`).
#[derive(Debug, Clone)]
pub struct ReconnectBackoff {
    initial: Duration,
    max: Duration,
    current: Duration,
}

impl Default for ReconnectBackoff {
    fn default() -> Self {
        Self::new(Duration::from_millis(500), Duration::from_secs(30))
    }
}

impl ReconnectBackoff {
    pub fn new(initial: Duration, max: Duration) -> Self {
        let initial = initial.max(Duration::from_millis(50));
        let max = max.max(initial);
        Self {
            initial,
            max,
            current: initial,
        }
    }

    /// Next reconnect delay with random ±20% jitter (avoids thundering-herd reconnects).
    /// The result is always clamped into `initial..=max`.
    pub fn next_delay(&mut self) -> Duration {
        let factor: f64 = rand::random_range(-BACKOFF_JITTER..=BACKOFF_JITTER);
        self.next_delay_with_jitter(factor)
    }

    /// Deterministic variant of [`ReconnectBackoff::next_delay`]: `factor` is clamped to
    /// `[-0.2, 0.2]` and applied multiplicatively; the result stays within `initial..=max`.
    pub fn next_delay_with_jitter(&mut self, factor: f64) -> Duration {
        let factor = if factor.is_finite() {
            factor.clamp(-BACKOFF_JITTER, BACKOFF_JITTER)
        } else {
            0.0
        };
        let base = self.current;
        let jittered = base.mul_f64(1.0 + factor).clamp(self.initial, self.max);
        self.current = self.current.saturating_mul(2).min(self.max);
        jittered
    }

    pub fn reset(&mut self) {
        self.current = self.initial;
    }
}

/// Classify a connection error message as FATAL (retrying can never succeed without user action):
/// MQTT auth/protocol rejections and TLS certificate validation failures.
///
/// Network I/O, EOF, timeout and DNS errors are transient and return `false`.
pub fn is_fatal_connection_error(err_msg: &str) -> bool {
    const FATAL_MARKERS: &[&str] = &[
        // MQTT CONNACK rejections (v3.1.1 + v5 reason codes).
        "NotAuthorized",
        "BadUserNameOrPassword",
        "BadUserNamePassword",
        "Banned",
        "ClientIdentifierNotValid",
        "BadClientId",
        "RefusedProtocolVersion",
        "UnsupportedProtocolVersion",
        "BadAuthenticationMethod",
        // TLS certificate validation failures (rustls `CertificateError`).
        "InvalidCertificate",
        "invalid peer certificate",
        "CertificateExpired",
        "CertNotYetValid",
        "UnknownIssuer",
        "BadSignature",
        "NotValidForName",
        "NotValidForNameContext",
        "CertificateRevoked",
        "certificate not valid",
        "certificate expired",
        "unknown certificate",
    ];
    let lower = err_msg.to_ascii_lowercase();
    FATAL_MARKERS
        .iter()
        .any(|m| lower.contains(&m.to_ascii_lowercase()))
}

/// Concise, secret-free diagnostic for a fatal connection error.
fn fatal_diagnostic(err_msg: &str) -> String {
    let lower = err_msg.to_ascii_lowercase();
    let reason = if lower.contains("baduser") {
        "broker rejected credentials (bad username or password)"
    } else if lower.contains("notauthorized") || lower.contains("banned") {
        "broker rejected the connection (not authorized)"
    } else if lower.contains("clientidentifier") || lower.contains("badclientid") {
        "broker rejected the client ID"
    } else if lower.contains("protocolversion") {
        "broker does not support this MQTT protocol version"
    } else if lower.contains("expired") || lower.contains("notyetvalid") {
        "TLS certificate expired or not yet valid"
    } else if lower.contains("unknownissuer") || lower.contains("unknown issuer") {
        "TLS certificate issuer is not trusted"
    } else if lower.contains("notvalidforname") || lower.contains("not valid for name") {
        "TLS certificate does not match the host name"
    } else if lower.contains("badsignature") {
        "TLS certificate signature/pin mismatch"
    } else if lower.contains("certificate") {
        "TLS certificate validation failed"
    } else {
        "broker rejected the connection"
    };
    format!("Fatal: {reason}. Not retrying; fix the configuration and reconnect.")
}

/// Whether two configs differ in any parameter that requires a fresh MQTT connection.
pub fn connection_params_changed(old: &BrokerConfig, new: &BrokerConfig) -> bool {
    old.scheme != new.scheme
        || old.host != new.host
        || old.port != new.port
        || old.ws_path != new.ws_path
        || old.client_id != new.client_id
        || old.username != new.username
        || old.mqtt_version != new.mqtt_version
        || old.clean_session != new.clean_session
        || old.keep_alive_secs != new.keep_alive_secs
        || old.allow_insecure_tls != new.allow_insecure_tls
        || old.ca_cert_path != new.ca_cert_path
        || old.client_cert_path != new.client_cert_path
        || old.client_key_path != new.client_key_path
        || old.pinned_cert_sha256 != new.pinned_cert_sha256
}

/// Deduplicate enabled subscriptions by topic (last wins, first-seen order preserved).
pub fn dedup_enabled_subscriptions(specs: &[SubscriptionSpec]) -> Vec<SubscriptionSpec> {
    let mut out: Vec<SubscriptionSpec> = Vec::new();
    for spec in specs.iter().filter(|s| s.enabled) {
        if let Some(existing) = out.iter_mut().find(|s| s.topic == spec.topic) {
            *existing = spec.clone();
        } else {
            out.push(spec.clone());
        }
    }
    out
}

/// Validate MQTT publish topic syntax (MQTT §4.7: non-empty, <= 65535 UTF-8 bytes, no `+` or `#`).
pub fn validate_publish_topic(topic: &str) -> Result<()> {
    if topic.is_empty() {
        return Err(MoteError::InvalidTopic {
            topic: topic.to_string(),
            reason: "topic cannot be empty".to_string(),
        });
    }
    if topic.len() > 65_535 {
        return Err(MoteError::InvalidTopic {
            topic: topic.chars().take(64).collect(),
            reason: "topic exceeds 65,535 UTF-8 bytes".to_string(),
        });
    }
    if topic.contains('+') || topic.contains('#') {
        return Err(MoteError::InvalidTopic {
            topic: topic.to_string(),
            reason: "publish topic cannot contain wildcards ('+' or '#')".to_string(),
        });
    }
    Ok(())
}

/// Validate MQTT subscribe filter syntax (non-empty, <= 65535 UTF-8 bytes, valid `+`/`#` placement).
pub fn validate_subscribe_topic(topic: &str) -> Result<()> {
    if topic.is_empty() {
        return Err(MoteError::InvalidTopic {
            topic: topic.to_string(),
            reason: "subscription filter cannot be empty".to_string(),
        });
    }
    if topic.len() > 65_535 {
        return Err(MoteError::InvalidTopic {
            topic: topic.chars().take(64).collect(),
            reason: "subscription filter exceeds 65,535 UTF-8 bytes".to_string(),
        });
    }
    let levels: Vec<&str> = topic.split('/').collect();
    for (idx, level) in levels.iter().enumerate() {
        if level.contains('#') && (*level != "#" || idx + 1 != levels.len()) {
            return Err(MoteError::InvalidTopic {
                topic: topic.to_string(),
                reason: "'#' wildcard must occupy the entire final level".to_string(),
            });
        }
        if level.contains('+') && *level != "+" {
            return Err(MoteError::InvalidTopic {
                topic: topic.to_string(),
                reason: "'+' wildcard must occupy an entire level".to_string(),
            });
        }
    }
    Ok(())
}

/// Backend-enforced safety guard for `PublishRequest`:
/// - Blocks all publishes on `read_only` brokers.
/// - Validates publish topic and QoS (`0..=2`).
/// - Requires `confirm_prod == true` on `BrokerEnvironment::Prod`.
/// - Requires `confirm_prod == true` when publishing an empty retained payload (clearing retained).
pub fn validate_publish_guard(config: &BrokerConfig, req: &PublishRequest) -> Result<()> {
    if config.read_only {
        return Err(MoteError::ReadOnlyBlocked);
    }
    validate_publish_topic(&req.topic)?;
    if req.qos > 2 {
        return Err(MoteError::InvalidQos(req.qos));
    }
    if config.env == BrokerEnvironment::Prod && !req.confirm_prod {
        return Err(MoteError::ProdConfirmationRequired {
            reason: format!(
                "publishing to PROD broker '{}' topic '{}'",
                config.name, req.topic
            ),
        });
    }
    if req.retain && req.payload.is_empty() && !req.confirm_prod {
        return Err(MoteError::ProdConfirmationRequired {
            reason: format!(
                "clearing retained message on topic '{}' requires explicit confirmation",
                req.topic
            ),
        });
    }
    Ok(())
}

/// Backend-enforced safety guard for explicit `ClearRetained` commands.
pub fn validate_clear_retained_guard(
    config: &BrokerConfig,
    topic: &str,
    confirm_prod: bool,
) -> Result<()> {
    if config.read_only {
        return Err(MoteError::ReadOnlyBlocked);
    }
    validate_publish_topic(topic)?;
    if !confirm_prod {
        let env_label = if config.env == BrokerEnvironment::Prod {
            "PROD broker"
        } else {
            "broker"
        };
        return Err(MoteError::ProdConfirmationRequired {
            reason: format!(
                "clearing retained topic '{}' on {} '{}' requires explicit confirmation",
                topic, env_label, config.name
            ),
        });
    }
    Ok(())
}

/// Prepare outgoing publish bytes (hex decoding OR macro expansion OR raw UTF-8).
pub fn prepare_publish_payload(req: &PublishRequest, seq: &mut u64) -> Result<Vec<u8>> {
    if req.hex_mode {
        parse_hex_payload(&req.payload)
    } else if req.expand_macros {
        Ok(expand(&req.payload, seq).into_bytes())
    } else {
        Ok(req.payload.as_bytes().to_vec())
    }
}

/// Build the target host string (`ws(s)://host:port/path` for WebSockets, raw host for TCP/TLS).
pub fn build_endpoint_host(config: &BrokerConfig) -> String {
    match config.scheme {
        ProtocolScheme::Mqtt | ProtocolScheme::Mqtts => config.host.clone(),
        ProtocolScheme::Ws | ProtocolScheme::Wss => {
            let scheme = match config.scheme {
                ProtocolScheme::Ws => "ws",
                ProtocolScheme::Wss => "wss",
                _ => unreachable!(),
            };
            let raw_path = config
                .ws_path
                .as_deref()
                .map(str::trim)
                .filter(|p| !p.is_empty())
                .unwrap_or("/mqtt");
            let path = if raw_path.starts_with('/') {
                raw_path.to_string()
            } else {
                format!("/{raw_path}")
            };
            format!("{scheme}://{}:{}{}", config.host, config.port, path)
        }
    }
}

/// Build a `rumqttc::Transport` matching `BrokerConfig`'s scheme & TLS settings.
pub fn build_transport(config: &BrokerConfig) -> Result<Transport> {
    match config.scheme {
        ProtocolScheme::Mqtt => Ok(Transport::Tcp),
        ProtocolScheme::Ws => Ok(Transport::Ws),
        ProtocolScheme::Mqtts => Ok(Transport::Tls(build_tls_config(config)?)),
        ProtocolScheme::Wss => Ok(Transport::Wss(build_tls_config(config)?)),
    }
}

/// Build a `rustls` `TlsConfiguration` supporting system roots, custom CA PEM, mTLS client certs,
/// optional TOFU SHA-256 certificate pinning, and explicit self-signed escape hatch.
pub fn build_tls_config(config: &BrokerConfig) -> Result<TlsConfiguration> {
    let mut roots = RootCertStore::empty();

    if let Some(ca_path) = config.ca_cert_path.as_deref().filter(|p| !p.trim().is_empty()) {
        let ca_certs = load_pem_certs(Path::new(ca_path))?;
        if ca_certs.is_empty() {
            return Err(MoteError::TlsConfig(format!(
                "no valid PEM certificates found in CA file '{ca_path}'"
            )));
        }
        let (added, _) = roots.add_parsable_certificates(ca_certs);
        if added == 0 {
            return Err(MoteError::TlsConfig(format!(
                "failed to parse any CA certificates in '{ca_path}'"
            )));
        }
    } else {
        let native = rustls_native_certs::load_native_certs();
        for cert in native.certs {
            let _ = roots.add(cert);
        }
    }

    let client_auth = match (
        config.client_cert_path.as_deref().filter(|p| !p.trim().is_empty()),
        config.client_key_path.as_deref().filter(|p| !p.trim().is_empty()),
    ) {
        (Some(cert_path), Some(key_path)) => {
            let certs = load_pem_certs(Path::new(cert_path))?;
            if certs.is_empty() {
                return Err(MoteError::TlsConfig(format!(
                    "no client certificates found in '{cert_path}'"
                )));
            }
            let key = load_pem_private_key(Path::new(key_path))?;
            Some((certs, key))
        }
        (Some(_), None) | (None, Some(_)) => {
            return Err(MoteError::TlsConfig(
                "mTLS requires both client_cert_path and client_key_path".to_string(),
            ));
        }
        (None, None) => None,
    };

    let mut tls_cfg = if let Some(pin) = config
        .pinned_cert_sha256
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let expected_sha256 = parse_sha256_fingerprint(pin)?;
        let verifier = Arc::new(PinnedSha256CertVerifier::new(expected_sha256));
        let builder = tls_client_builder()?
            .dangerous()
            .with_custom_certificate_verifier(verifier);
        match client_auth {
            Some((certs, key)) => builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| MoteError::TlsConfig(format!("invalid mTLS credentials: {e}")))?,
            None => builder.with_no_client_auth(),
        }
    } else if config.allow_insecure_tls {
        let verifier = Arc::new(InsecureSkipCertVerifier::new());
        let builder = tls_client_builder()?
            .dangerous()
            .with_custom_certificate_verifier(verifier);
        match client_auth {
            Some((certs, key)) => builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| MoteError::TlsConfig(format!("invalid mTLS credentials: {e}")))?,
            None => builder.with_no_client_auth(),
        }
    } else {
        let builder = tls_client_builder()?.with_root_certificates(roots);
        match client_auth {
            Some((certs, key)) => builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| MoteError::TlsConfig(format!("invalid mTLS credentials: {e}")))?,
            None => builder.with_no_client_auth(),
        }
    };

    if matches!(config.scheme, ProtocolScheme::Wss) {
        tls_cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    }

    Ok(TlsConfiguration::Rustls(Arc::new(tls_cfg)))
}

/// Normalize and parse a SHA-256 hex fingerprint (supports `AA:BB:...`, spaces, lowercase/uppercase).
pub fn parse_sha256_fingerprint(input: &str) -> Result<[u8; 32]> {
    let hex_only: String = input
        .chars()
        .filter(|c| !matches!(c, ':' | ' ' | '\t' | '\n' | '\r' | '-'))
        .collect();
    if hex_only.len() != 64 || !hex_only.chars().all(|c| c.is_ascii_hexdigit()) {
        return Err(MoteError::TlsConfig(format!(
            "invalid SHA-256 fingerprint '{input}': expected 64 hex characters"
        )));
    }
    let mut out = [0u8; 32];
    let (chunks, _) = hex_only.as_bytes().as_chunks::<2>();
    for (idx, chunk) in chunks.iter().enumerate() {
        let s = std::str::from_utf8(chunk).expect("ascii hex");
        out[idx] = u8::from_str_radix(s, 16)
            .map_err(|e| MoteError::TlsConfig(format!("invalid SHA-256 hex: {e}")))?;
    }
    Ok(out)
}

/// Compute lowercase hex SHA-256 fingerprint of a DER-encoded X.509 certificate.
pub fn cert_sha256_hex(cert_der: &[u8]) -> String {
    let digest = Sha256::digest(cert_der);
    let mut s = String::with_capacity(64);
    for byte in digest {
        s.push_str(&format!("{byte:02x}"));
    }
    s
}

#[allow(deprecated)]
fn tls_crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

fn tls_client_builder(
) -> Result<rustls::ConfigBuilder<ClientConfig, rustls::WantsVerifier>> {
    ClientConfig::builder_with_provider(tls_crypto_provider())
        .with_safe_default_protocol_versions()
        .map_err(|e| MoteError::TlsConfig(format!("failed to initialize TLS versions: {e}")))
}

#[derive(Debug)]
struct PinnedSha256CertVerifier {
    expected: [u8; 32],
    supported: rustls::crypto::WebPkiSupportedAlgorithms,
}

impl PinnedSha256CertVerifier {
    fn new(expected: [u8; 32]) -> Self {
        Self {
            expected,
            supported: tls_crypto_provider().signature_verification_algorithms,
        }
    }
}

impl ServerCertVerifier for PinnedSha256CertVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, RustlsError> {
        let actual = Sha256::digest(end_entity.as_ref());
        if actual.as_slice() == self.expected.as_slice() {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(RustlsError::InvalidCertificate(CertificateError::BadSignature))
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, RustlsError> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.supported)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, RustlsError> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.supported)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.supported.supported_schemes()
    }
}

#[derive(Debug)]
struct InsecureSkipCertVerifier {
    supported: rustls::crypto::WebPkiSupportedAlgorithms,
}

impl InsecureSkipCertVerifier {
    fn new() -> Self {
        Self {
            supported: tls_crypto_provider().signature_verification_algorithms,
        }
    }
}

impl ServerCertVerifier for InsecureSkipCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, RustlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, RustlsError> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.supported)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, RustlsError> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.supported)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.supported.supported_schemes()
    }
}

fn load_pem_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let pem_text = std::fs::read_to_string(path).map_err(|e| {
        MoteError::TlsConfig(format!("failed to read PEM cert '{}': {e}", path.display()))
    })?;
    let mut certs = Vec::new();
    for (label, der) in parse_pem_blocks(&pem_text)? {
        if label == "CERTIFICATE" || label == "TRUSTED CERTIFICATE" {
            certs.push(CertificateDer::from(der));
        }
    }
    Ok(certs)
}

fn load_pem_private_key(path: &Path) -> Result<PrivateKeyDer<'static>> {
    let pem_text = std::fs::read_to_string(path).map_err(|e| {
        MoteError::TlsConfig(format!("failed to read PEM key '{}': {e}", path.display()))
    })?;
    for (label, der) in parse_pem_blocks(&pem_text)? {
        match label.as_str() {
            "PRIVATE KEY" => return Ok(PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(der))),
            "RSA PRIVATE KEY" => return Ok(PrivateKeyDer::Pkcs1(PrivatePkcs1KeyDer::from(der))),
            "EC PRIVATE KEY" => return Ok(PrivateKeyDer::Sec1(PrivateSec1KeyDer::from(der))),
            _ => {}
        }
    }
    Err(MoteError::TlsConfig(format!(
        "no supported unencrypted private key (PKCS#8/PKCS#1/SEC1) found in '{}'",
        path.display()
    )))
}

fn parse_pem_blocks(pem: &str) -> Result<Vec<(String, Vec<u8>)>> {
    let mut blocks = Vec::new();
    let mut current_label: Option<String> = None;
    let mut b64_buf = String::new();

    for line in pem.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("-----BEGIN ") {
            if let Some(label) = rest.strip_suffix("-----") {
                current_label = Some(label.trim().to_string());
                b64_buf.clear();
            }
        } else if let Some(rest) = trimmed.strip_prefix("-----END ") {
            if let Some(end_label) = rest.strip_suffix("-----") {
                if let Some(label) = current_label.take() {
                    if label == end_label.trim() {
                        let der = base64::engine::general_purpose::STANDARD
                            .decode(b64_buf.as_bytes())
                            .map_err(|e| {
                                MoteError::TlsConfig(format!(
                                    "invalid base64 in PEM block '{label}': {e}"
                                ))
                            })?;
                        blocks.push((label, der));
                    }
                }
                b64_buf.clear();
            }
        } else if current_label.is_some() && !trimmed.is_empty() && !trimmed.contains(':') {
            b64_buf.push_str(trimmed);
        }
    }

    Ok(blocks)
}

/// Async handle to a spawned `MqttBrokerActor`.
#[derive(Debug, Clone)]
pub struct BrokerHandle {
    broker_id: String,
    cmd_tx: mpsc::Sender<BrokerCommand>,
    dropped_inbound: Arc<AtomicU64>,
}

impl BrokerHandle {
    /// Total inbound MQTT messages dropped by this actor because the event channel was full
    /// (backpressure). Lock-free; monotonically increasing for the actor's lifetime.
    pub fn dropped_inbound(&self) -> u64 {
        self.dropped_inbound.load(Ordering::Relaxed)
    }

    pub fn broker_id(&self) -> &str {
        &self.broker_id
    }

    pub fn command_sender(&self) -> mpsc::Sender<BrokerCommand> {
        self.cmd_tx.clone()
    }

    pub async fn connect(&self, password: Option<String>) -> Result<()> {
        self.cmd_tx
            .send(BrokerCommand::Connect {
                password: password.map(Zeroizing::new),
            })
            .await
            .map_err(|_| MoteError::ChannelClosed(self.broker_id.clone()))
    }

    pub async fn disconnect(&self) -> Result<()> {
        self.cmd_tx
            .send(BrokerCommand::Disconnect)
            .await
            .map_err(|_| MoteError::ChannelClosed(self.broker_id.clone()))
    }

    pub async fn subscribe(&self, spec: SubscriptionSpec) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(BrokerCommand::Subscribe {
                spec,
                reply: Some(tx),
            })
            .await
            .map_err(|_| MoteError::ChannelClosed(self.broker_id.clone()))?;
        rx.await
            .map_err(|_| MoteError::ChannelClosed(self.broker_id.clone()))?
    }

    pub async fn unsubscribe(&self, topic: String) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(BrokerCommand::Unsubscribe {
                topic,
                reply: Some(tx),
            })
            .await
            .map_err(|_| MoteError::ChannelClosed(self.broker_id.clone()))?;
        rx.await
            .map_err(|_| MoteError::ChannelClosed(self.broker_id.clone()))?
    }

    pub async fn publish(&self, request: PublishRequest) -> Result<MessageRecord> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(BrokerCommand::Publish {
                request,
                reply: Some(tx),
            })
            .await
            .map_err(|_| MoteError::ChannelClosed(self.broker_id.clone()))?;
        rx.await
            .map_err(|_| MoteError::ChannelClosed(self.broker_id.clone()))?
    }

    pub async fn clear_retained(&self, topic: String, confirm_prod: bool) -> Result<MessageRecord> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(BrokerCommand::ClearRetained {
                topic,
                confirm_prod,
                reply: Some(tx),
            })
            .await
            .map_err(|_| MoteError::ChannelClosed(self.broker_id.clone()))?;
        rx.await
            .map_err(|_| MoteError::ChannelClosed(self.broker_id.clone()))?
    }

    pub async fn update_config(&self, config: BrokerConfig) -> Result<()> {
        self.cmd_tx
            .send(BrokerCommand::UpdateConfig {
                config: Box::new(config),
            })
            .await
            .map_err(|_| MoteError::ChannelClosed(self.broker_id.clone()))
    }

    pub async fn shutdown(&self) -> Result<()> {
        self.cmd_tx
            .send(BrokerCommand::Shutdown)
            .await
            .map_err(|_| MoteError::ChannelClosed(self.broker_id.clone()))
    }
}

enum ActiveClient {
    V4(rumqttc::AsyncClient),
    V5(rumqttc::v5::AsyncClient),
}

enum ActiveEventLoop {
    V4(Box<rumqttc::EventLoop>),
    V5(Box<rumqttc::v5::EventLoop>),
}

enum PollOutcome {
    ConnAck,
    Publish(Box<MessageRecord>),
    Other,
    Error(String),
}

impl ActiveClient {
    async fn subscribe(&self, spec: &SubscriptionSpec) -> Result<()> {
        validate_subscribe_topic(&spec.topic)?;
        match self {
            ActiveClient::V4(c) => {
                let qos = to_v4_qos(spec.qos)?;
                c.subscribe(&spec.topic, qos)
                    .await
                    .map_err(|e| MoteError::Connection(e.to_string()))
            }
            ActiveClient::V5(c) => {
                let qos = to_v5_qos(spec.qos)?;
                let mut filter = rumqttc::v5::mqttbytes::v5::Filter::new(&spec.topic, qos);
                filter.nolocal = spec.no_local;
                filter.preserve_retain = spec.retain_as_published;
                filter.retain_forward_rule = match spec.retain_handling {
                    1 => rumqttc::v5::mqttbytes::v5::RetainForwardRule::OnNewSubscribe,
                    2 => rumqttc::v5::mqttbytes::v5::RetainForwardRule::Never,
                    _ => rumqttc::v5::mqttbytes::v5::RetainForwardRule::OnEverySubscribe,
                };
                c.subscribe_many(std::iter::once(filter))
                    .await
                    .map_err(|e| MoteError::Connection(e.to_string()))
            }
        }
    }

    async fn unsubscribe(&self, topic: &str) -> Result<()> {
        match self {
            ActiveClient::V4(c) => c
                .unsubscribe(topic)
                .await
                .map_err(|e| MoteError::Connection(e.to_string())),
            ActiveClient::V5(c) => c
                .unsubscribe(topic)
                .await
                .map_err(|e| MoteError::Connection(e.to_string())),
        }
    }

    async fn publish(&self, topic: &str, qos: u8, retain: bool, payload: Vec<u8>) -> Result<()> {
        match self {
            ActiveClient::V4(c) => {
                let q = to_v4_qos(qos)?;
                c.publish(topic, q, retain, payload)
                    .await
                    .map_err(|e| MoteError::Connection(e.to_string()))
            }
            ActiveClient::V5(c) => {
                let q = to_v5_qos(qos)?;
                c.publish(topic, q, retain, payload)
                    .await
                    .map_err(|e| MoteError::Connection(e.to_string()))
            }
        }
    }

    async fn disconnect(&self) {
        match self {
            ActiveClient::V4(c) => {
                let _ = c.disconnect().await;
            }
            ActiveClient::V5(c) => {
                let _ = c.disconnect().await;
            }
        }
    }
}

impl ActiveEventLoop {
    /// Poll until the outgoing MQTT `DISCONNECT` has been written/flushed, or an error occurs.
    /// Returns `true` when `Outgoing::Disconnect` was observed.
    async fn drain_until_disconnect(&mut self) -> bool {
        loop {
            match self {
                ActiveEventLoop::V4(ev) => match ev.poll().await {
                    Ok(rumqttc::Event::Outgoing(rumqttc::Outgoing::Disconnect)) => return true,
                    Ok(_) => {}
                    Err(_) => return false,
                },
                ActiveEventLoop::V5(ev) => match ev.poll().await {
                    Ok(rumqttc::v5::Event::Outgoing(rumqttc::Outgoing::Disconnect)) => return true,
                    Ok(_) => {}
                    Err(_) => return false,
                },
            }
        }
    }

    async fn poll(&mut self, broker_id: &str, next_msg_id: &mut u64) -> PollOutcome {
        match self {
            ActiveEventLoop::V4(ev) => match ev.poll().await {
                Ok(rumqttc::Event::Incoming(rumqttc::Packet::ConnAck(_))) => PollOutcome::ConnAck,
                Ok(rumqttc::Event::Incoming(rumqttc::Packet::Publish(p))) => {
                    *next_msg_id = next_msg_id.saturating_add(1);
                    let rec = build_message_record(
                        *next_msg_id,
                        broker_id,
                        p.topic,
                        Utc::now().timestamp_millis(),
                        from_v4_qos(p.qos),
                        p.retain,
                        false,
                        &p.payload,
                        None,
                    );
                    PollOutcome::Publish(Box::new(rec))
                }
                Ok(_) => PollOutcome::Other,
                Err(e) => PollOutcome::Error(e.to_string()),
            },
            ActiveEventLoop::V5(ev) => match ev.poll().await {
                Ok(rumqttc::v5::Event::Incoming(rumqttc::v5::mqttbytes::v5::Packet::ConnAck(_))) => {
                    PollOutcome::ConnAck
                }
                Ok(rumqttc::v5::Event::Incoming(rumqttc::v5::mqttbytes::v5::Packet::Publish(p))) => {
                    *next_msg_id = next_msg_id.saturating_add(1);
                    let topic = String::from_utf8_lossy(&p.topic).into_owned();
                    let v5_meta = p.properties.map(|props| MqttV5Meta {
                        content_type: props.content_type,
                        response_topic: props.response_topic,
                        message_expiry_interval: props.message_expiry_interval,
                        correlation_data_hex: props.correlation_data.map(|cd| {
                            cd.iter()
                                .map(|b| format!("{b:02x}"))
                                .collect::<Vec<_>>()
                                .join(" ")
                        }),
                        user_properties: props.user_properties,
                    });
                    let rec = build_message_record(
                        *next_msg_id,
                        broker_id,
                        topic,
                        Utc::now().timestamp_millis(),
                        from_v5_qos(p.qos),
                        p.retain,
                        false,
                        &p.payload,
                        v5_meta,
                    );
                    PollOutcome::Publish(Box::new(rec))
                }
                Ok(_) => PollOutcome::Other,
                Err(e) => PollOutcome::Error(e.to_string()),
            },
        }
    }
}

/// Isolated async MQTT actor owning one broker connection (`v3.1.1` or `v5.0`),
/// exponential reconnect backoff, and backend-enforced PROD/read-only safety guards.
pub struct MqttBrokerActor {
    config: BrokerConfig,
    cmd_rx: mpsc::Receiver<BrokerCommand>,
    event_tx: mpsc::Sender<BrokerEvent>,
    client: Option<ActiveClient>,
    event_loop: Option<ActiveEventLoop>,
    backoff: ReconnectBackoff,
    next_msg_id: u64,
    macro_seq: u64,
    want_connected: bool,
    /// True between a successful `ConnAck` and the next error/disconnect (a live MQTT socket).
    socket_up: bool,
    dropped_inbound: Arc<AtomicU64>,
}

impl MqttBrokerActor {
    /// Spawn a new isolated `MqttBrokerActor` task on the current Tokio runtime.
    pub fn spawn(config: BrokerConfig, event_tx: mpsc::Sender<BrokerEvent>) -> BrokerHandle {
        let broker_id = config.id.clone();
        let (cmd_tx, cmd_rx) = mpsc::channel(DEFAULT_COMMAND_CHANNEL_CAP);
        let actor = Self {
            config,
            cmd_rx,
            event_tx,
            client: None,
            event_loop: None,
            backoff: ReconnectBackoff::default(),
            next_msg_id: 0,
            macro_seq: 1,
            want_connected: false,
            socket_up: false,
            dropped_inbound: Arc::new(AtomicU64::new(0)),
        };
        let dropped_inbound = Arc::clone(&actor.dropped_inbound);
        tokio::spawn(actor.run());
        BrokerHandle {
            broker_id,
            cmd_tx,
            dropped_inbound,
        }
    }

    async fn run(mut self) {
        let mut reconnect_sleep: Option<std::pin::Pin<Box<tokio::time::Sleep>>> = None;

        loop {
            if let Some(sleep) = reconnect_sleep.as_mut() {
                tokio::select! {
                    biased;
                    cmd = self.cmd_rx.recv() => {
                        match cmd {
                            Some(cmd) => {
                                if !self.handle_command(cmd, &mut reconnect_sleep).await {
                                    break;
                                }
                            }
                            None => break,
                        }
                    }
                    _ = sleep.as_mut() => {
                        reconnect_sleep = None;
                        // Next loop iteration resumes polling event_loop.
                    }
                }
                continue;
            }

            if self.want_connected && self.event_loop.is_some() {
                let broker_id = self.config.id.clone();
                let mut next_id = self.next_msg_id;
                let ev = self.event_loop.as_mut().expect("event_loop checked Some");

                tokio::select! {
                    biased;
                    cmd = self.cmd_rx.recv() => {
                        self.next_msg_id = next_id;
                        match cmd {
                            Some(cmd) => {
                                if !self.handle_command(cmd, &mut reconnect_sleep).await {
                                    break;
                                }
                            }
                            None => break,
                        }
                    }
                    outcome = ev.poll(&broker_id, &mut next_id) => {
                        self.next_msg_id = next_id;
                        self.handle_poll_outcome(outcome, &mut reconnect_sleep).await;
                    }
                }
            } else {
                match self.cmd_rx.recv().await {
                    Some(cmd) => {
                        if !self.handle_command(cmd, &mut reconnect_sleep).await {
                            break;
                        }
                    }
                    None => break,
                }
            }
        }

        self.want_connected = false;
        self.disconnect_gracefully().await;
        self.emit_status(ConnectionStatus::Disconnected, None).await;
    }

    /// Tear down the current MQTT session. When a live socket exists, queue an MQTT
    /// `DISCONNECT` and poll the event loop (bounded by 250 ms) until it is flushed, so the
    /// broker sees a clean close (no spurious Last Will) and no duplicate sockets linger.
    async fn disconnect_gracefully(&mut self) {
        let client = self.client.take();
        let event_loop = self.event_loop.take();
        let socket_up = std::mem::replace(&mut self.socket_up, false);
        let (Some(client), Some(mut event_loop)) = (client, event_loop) else {
            return;
        };
        if !socket_up {
            // No established session: dropping the loop cancels any in-flight connect attempt.
            return;
        }
        let flush = async {
            client.disconnect().await;
            event_loop.drain_until_disconnect().await
        };
        match tokio::time::timeout(GRACEFUL_DISCONNECT_TIMEOUT, flush).await {
            Ok(true) => debug!(broker_id = %self.config.id, "MQTT DISCONNECT flushed"),
            Ok(false) => debug!(broker_id = %self.config.id, "connection closed before DISCONNECT"),
            Err(_) => debug!(broker_id = %self.config.id, "graceful DISCONNECT timed out"),
        }
    }

    async fn handle_command(
        &mut self,
        cmd: BrokerCommand,
        reconnect_sleep: &mut Option<std::pin::Pin<Box<tokio::time::Sleep>>>,
    ) -> bool {
        match cmd {
            BrokerCommand::Connect { password } => {
                *reconnect_sleep = None;
                self.backoff.reset();
                // A repeat Connect must never leave two live sockets behind.
                self.want_connected = false;
                self.disconnect_gracefully().await;
                self.emit_status(ConnectionStatus::Connecting, None).await;
                match build_client_and_loop(&self.config, password.as_deref()) {
                    Ok((client, event_loop)) => {
                        self.client = Some(client);
                        self.event_loop = Some(event_loop);
                        self.want_connected = true;
                    }
                    Err(err) => {
                        self.client = None;
                        self.event_loop = None;
                        self.want_connected = false;
                        self.emit_status(ConnectionStatus::Error, Some(err.to_string()))
                            .await;
                    }
                }
                true
            }
            BrokerCommand::Disconnect => {
                *reconnect_sleep = None;
                self.want_connected = false;
                self.disconnect_gracefully().await;
                self.emit_status(ConnectionStatus::Disconnected, None).await;
                true
            }
            BrokerCommand::Subscribe { spec, reply } => {
                let res = match &self.client {
                    Some(client) => client.subscribe(&spec).await,
                    None => Err(MoteError::NotConnected(self.config.id.clone())),
                };
                if res.is_ok() {
                    if let Some(existing) = self
                        .config
                        .subscriptions
                        .iter_mut()
                        .find(|s| s.topic == spec.topic)
                    {
                        *existing = spec;
                    } else {
                        self.config.subscriptions.push(spec);
                    }
                }
                if let Some(tx) = reply {
                    let _ = tx.send(res);
                }
                true
            }
            BrokerCommand::Unsubscribe { topic, reply } => {
                let res = match &self.client {
                    Some(client) => client.unsubscribe(&topic).await,
                    None => Err(MoteError::NotConnected(self.config.id.clone())),
                };
                if res.is_ok() {
                    self.config.subscriptions.retain(|s| s.topic != topic);
                }
                if let Some(tx) = reply {
                    let _ = tx.send(res);
                }
                true
            }
            BrokerCommand::Publish { request, reply } => {
                let res = self.execute_publish(request).await;
                if let Some(tx) = reply {
                    let _ = tx.send(res);
                }
                true
            }
            BrokerCommand::ClearRetained {
                topic,
                confirm_prod,
                reply,
            } => {
                let res = self.execute_clear_retained(topic, confirm_prod).await;
                if let Some(tx) = reply {
                    let _ = tx.send(res);
                }
                true
            }
            BrokerCommand::UpdateConfig { config } => {
                if self.client.is_some() && connection_params_changed(&self.config, &config) {
                    info!(
                        broker_id = %self.config.id,
                        "connection parameters changed; they apply on the next Connect \
                         (current session left untouched)"
                    );
                }
                self.config = *config;
                true
            }
            BrokerCommand::Shutdown => false,
        }
    }

    async fn execute_publish(&mut self, request: PublishRequest) -> Result<MessageRecord> {
        validate_publish_guard(&self.config, &request)?;
        let client = self
            .client
            .as_ref()
            .ok_or_else(|| MoteError::NotConnected(self.config.id.clone()))?;

        let payload_bytes = prepare_publish_payload(&request, &mut self.macro_seq)?;
        client
            .publish(&request.topic, request.qos, request.retain, payload_bytes.clone())
            .await?;

        self.next_msg_id = self.next_msg_id.saturating_add(1);
        let record = build_message_record(
            self.next_msg_id,
            &self.config.id,
            &request.topic,
            Utc::now().timestamp_millis(),
            request.qos,
            request.retain,
            true,
            &payload_bytes,
            None,
        );
        let _ = self
            .event_tx
            .try_send(BrokerEvent::MessagePublished(record.clone()));
        Ok(record)
    }

    async fn execute_clear_retained(
        &mut self,
        topic: String,
        confirm_prod: bool,
    ) -> Result<MessageRecord> {
        validate_clear_retained_guard(&self.config, &topic, confirm_prod)?;
        let client = self
            .client
            .as_ref()
            .ok_or_else(|| MoteError::NotConnected(self.config.id.clone()))?;

        client.publish(&topic, 1, true, Vec::new()).await?;

        self.next_msg_id = self.next_msg_id.saturating_add(1);
        let record = build_message_record(
            self.next_msg_id,
            &self.config.id,
            &topic,
            Utc::now().timestamp_millis(),
            1,
            true,
            true,
            &[],
            None,
        );
        let _ = self
            .event_tx
            .try_send(BrokerEvent::MessagePublished(record.clone()));
        Ok(record)
    }

    async fn handle_poll_outcome(
        &mut self,
        outcome: PollOutcome,
        reconnect_sleep: &mut Option<std::pin::Pin<Box<tokio::time::Sleep>>>,
    ) {
        match outcome {
            PollOutcome::ConnAck => {
                info!(broker_id = %self.config.id, "MQTT connected");
                self.backoff.reset();
                self.socket_up = true;
                self.emit_status(ConnectionStatus::Connected, None).await;

                // Automatically subscribe to all enabled SubscriptionSpecs on connect/reconnect,
                // deduplicated by topic (last wins) so reconnects never double-subscribe.
                if let Some(client) = &self.client {
                    let specs = dedup_enabled_subscriptions(&self.config.subscriptions);
                    for spec in specs {
                        if let Err(e) = client.subscribe(&spec).await {
                            warn!(
                                broker_id = %self.config.id,
                                topic = %spec.topic,
                                error = %e,
                                "auto-subscribe failed"
                            );
                        }
                    }
                }
            }
            PollOutcome::Publish(record) => {
                if self
                    .event_tx
                    .try_send(BrokerEvent::MessageReceived(*record))
                    .is_err()
                {
                    let total = self
                        .dropped_inbound
                        .fetch_add(1, Ordering::Relaxed)
                        .saturating_add(1);
                    if total == 1 || total.is_power_of_two() {
                        warn!(
                            broker_id = %self.config.id,
                            total_dropped = total,
                            "event channel full; dropped inbound message(s) (backpressure)"
                        );
                    }
                }
            }
            PollOutcome::Other => {}
            PollOutcome::Error(err_msg) => {
                self.socket_up = false;
                if is_fatal_connection_error(&err_msg) {
                    warn!(broker_id = %self.config.id, error = %err_msg, "fatal MQTT connection error; not retrying");
                    self.want_connected = false;
                    self.client = None;
                    self.event_loop = None;
                    *reconnect_sleep = None;
                    self.emit_status(ConnectionStatus::Error, Some(fatal_diagnostic(&err_msg)))
                        .await;
                    return;
                }
                warn!(broker_id = %self.config.id, error = %err_msg, "MQTT connection error");
                let delay = self.backoff.next_delay();
                self.emit_status(
                    ConnectionStatus::Reconnecting,
                    Some(format!("{err_msg} (retrying in {}ms)", delay.as_millis())),
                )
                .await;
                *reconnect_sleep = Some(Box::pin(tokio::time::sleep(delay)));
            }
        }
    }

    async fn emit_status(&mut self, status: ConnectionStatus, detail: Option<String>) {
        let _ = self
            .event_tx
            .send(BrokerEvent::StatusChanged {
                broker_id: self.config.id.clone(),
                status,
                detail,
            })
            .await;
    }
}

fn build_client_and_loop(
    config: &BrokerConfig,
    password: Option<&String>,
) -> Result<(ActiveClient, ActiveEventLoop)> {
    let host = build_endpoint_host(config);
    let transport = build_transport(config)?;
    let keep_alive = Duration::from_secs(config.keep_alive_secs.max(5) as u64);

    match config.mqtt_version {
        MqttVersion::V311 => {
            let mut opts = rumqttc::MqttOptions::new(&config.client_id, host, config.port);
            opts.set_keep_alive(keep_alive);
            opts.set_clean_session(config.clean_session);
            opts.set_max_packet_size(DEFAULT_MAX_PACKET_SIZE, DEFAULT_MAX_PACKET_SIZE);
            opts.set_transport(transport);
            if let Some(username) = config.username.as_deref().filter(|u| !u.is_empty()) {
                opts.set_credentials(username, password.map(String::as_str).unwrap_or(""));
            }
            if let Some(will) = &config.will {
                if !will.topic.is_empty() {
                    let qos = to_v4_qos(will.qos)?;
                    opts.set_last_will(rumqttc::LastWill::new(
                        &will.topic,
                        will.payload.as_bytes().to_vec(),
                        qos,
                        will.retain,
                    ));
                }
            }
            let (client, event_loop) = rumqttc::AsyncClient::new(opts, RUMQTTC_REQUEST_CAP);
            Ok((
                ActiveClient::V4(client),
                ActiveEventLoop::V4(Box::new(event_loop)),
            ))
        }
        MqttVersion::V50 => {
            let mut opts = rumqttc::v5::MqttOptions::new(&config.client_id, host, config.port);
            opts.set_keep_alive(keep_alive);
            opts.set_clean_start(config.clean_session);
            opts.set_max_packet_size(Some(DEFAULT_MAX_PACKET_SIZE as u32));
            opts.set_transport(transport);
            if let Some(username) = config.username.as_deref().filter(|u| !u.is_empty()) {
                opts.set_credentials(username, password.map(String::as_str).unwrap_or(""));
            }
            if let Some(will) = &config.will {
                if !will.topic.is_empty() {
                    let qos = to_v5_qos(will.qos)?;
                    opts.set_last_will(rumqttc::v5::mqttbytes::v5::LastWill::new(
                        &will.topic,
                        will.payload.as_bytes().to_vec(),
                        qos,
                        will.retain,
                        None,
                    ));
                }
            }
            let (client, event_loop) = rumqttc::v5::AsyncClient::new(opts, RUMQTTC_REQUEST_CAP);
            Ok((
                ActiveClient::V5(client),
                ActiveEventLoop::V5(Box::new(event_loop)),
            ))
        }
    }
}

fn to_v4_qos(qos: u8) -> Result<rumqttc::QoS> {
    match qos {
        0 => Ok(rumqttc::QoS::AtMostOnce),
        1 => Ok(rumqttc::QoS::AtLeastOnce),
        2 => Ok(rumqttc::QoS::ExactlyOnce),
        other => Err(MoteError::InvalidQos(other)),
    }
}

fn from_v4_qos(qos: rumqttc::QoS) -> u8 {
    match qos {
        rumqttc::QoS::AtMostOnce => 0,
        rumqttc::QoS::AtLeastOnce => 1,
        rumqttc::QoS::ExactlyOnce => 2,
    }
}

fn to_v5_qos(qos: u8) -> Result<rumqttc::v5::mqttbytes::QoS> {
    match qos {
        0 => Ok(rumqttc::v5::mqttbytes::QoS::AtMostOnce),
        1 => Ok(rumqttc::v5::mqttbytes::QoS::AtLeastOnce),
        2 => Ok(rumqttc::v5::mqttbytes::QoS::ExactlyOnce),
        other => Err(MoteError::InvalidQos(other)),
    }
}

fn from_v5_qos(qos: rumqttc::v5::mqttbytes::QoS) -> u8 {
    match qos {
        rumqttc::v5::mqttbytes::QoS::AtMostOnce => 0,
        rumqttc::v5::mqttbytes::QoS::AtLeastOnce => 1,
        rumqttc::v5::mqttbytes::QoS::ExactlyOnce => 2,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_broker(env: BrokerEnvironment, read_only: bool) -> BrokerConfig {
        BrokerConfig {
            id: "broker-1".to_string(),
            name: "SmartRack".to_string(),
            scheme: ProtocolScheme::Mqtt,
            host: "10.8.1.84".to_string(),
            port: 1883,
            ws_path: None,
            client_id: "mote-test".to_string(),
            username: None,
            secret_ref: None,
            mqtt_version: MqttVersion::V50,
            keep_alive_secs: 30,
            clean_session: true,
            env,
            read_only,
            allow_insecure_tls: false,
            ca_cert_path: None,
            client_cert_path: None,
            client_key_path: None,
            pinned_cert_sha256: None,
            persist_history: false,
            will: None,
            subscriptions: Vec::new(),
        }
    }

    fn sample_publish(topic: &str, payload: &str, retain: bool, confirm_prod: bool) -> PublishRequest {
        PublishRequest {
            broker_id: "broker-1".to_string(),
            topic: topic.to_string(),
            payload: payload.to_string(),
            qos: 1,
            retain,
            hex_mode: false,
            expand_macros: false,
            confirm_prod,
        }
    }

    #[test]
    fn blocks_publish_and_clear_on_read_only_broker() {
        let cfg = sample_broker(BrokerEnvironment::Dev, true);
        let req = sample_publish("test/topic", "hello", false, true);
        assert!(matches!(
            validate_publish_guard(&cfg, &req),
            Err(MoteError::ReadOnlyBlocked)
        ));
        assert!(matches!(
            validate_clear_retained_guard(&cfg, "test/topic", true),
            Err(MoteError::ReadOnlyBlocked)
        ));
    }

    #[test]
    fn prod_broker_requires_explicit_confirm_prod() {
        let cfg = sample_broker(BrokerEnvironment::Prod, false);

        let unconfirmed = sample_publish("factory/cmd", r#"{"stop":true}"#, false, false);
        assert!(matches!(
            validate_publish_guard(&cfg, &unconfirmed),
            Err(MoteError::ProdConfirmationRequired { .. })
        ));

        let confirmed = sample_publish("factory/cmd", r#"{"stop":true}"#, false, true);
        assert!(validate_publish_guard(&cfg, &confirmed).is_ok());
    }

    #[test]
    fn empty_retained_clear_requires_confirmation_even_on_dev() {
        let cfg = sample_broker(BrokerEnvironment::Dev, false);

        let clear_unconfirmed = sample_publish("sensor/retained", "", true, false);
        assert!(matches!(
            validate_publish_guard(&cfg, &clear_unconfirmed),
            Err(MoteError::ProdConfirmationRequired { .. })
        ));

        let clear_confirmed = sample_publish("sensor/retained", "", true, true);
        assert!(validate_publish_guard(&cfg, &clear_confirmed).is_ok());

        assert!(matches!(
            validate_clear_retained_guard(&cfg, "sensor/retained", false),
            Err(MoteError::ProdConfirmationRequired { .. })
        ));
        assert!(validate_clear_retained_guard(&cfg, "sensor/retained", true).is_ok());
    }

    #[test]
    fn rejects_invalid_topics_and_qos() {
        let cfg = sample_broker(BrokerEnvironment::Dev, false);
        let wildcard_req = sample_publish("factory/+/cmd", "1", false, true);
        assert!(matches!(
            validate_publish_guard(&cfg, &wildcard_req),
            Err(MoteError::InvalidTopic { .. })
        ));

        let mut bad_qos = sample_publish("factory/cmd", "1", false, true);
        bad_qos.qos = 3;
        assert!(matches!(
            validate_publish_guard(&cfg, &bad_qos),
            Err(MoteError::InvalidQos(3))
        ));
    }

    #[test]
    fn builds_ws_and_wss_endpoint_urls_and_tls_configs() {
        let mut cfg = sample_broker(BrokerEnvironment::Dev, false);
        cfg.scheme = ProtocolScheme::Wss;
        cfg.port = 8084;
        cfg.ws_path = Some("mqtt".to_string());
        assert_eq!(build_endpoint_host(&cfg), "wss://10.8.1.84:8084/mqtt");

        cfg.allow_insecure_tls = true;
        assert!(build_tls_config(&cfg).is_ok());

        cfg.allow_insecure_tls = false;
        cfg.pinned_cert_sha256 = Some(
            "00:11:22:33:44:55:66:77:88:99:aa:bb:cc:dd:ee:ff:00:11:22:33:44:55:66:77:88:99:aa:bb:cc:dd:ee:ff"
                .to_string(),
        );
        assert!(build_tls_config(&cfg).is_ok());

        cfg.pinned_cert_sha256 = Some("not-a-valid-hash".to_string());
        assert!(build_tls_config(&cfg).is_err());
    }

    #[test]
    fn reconnect_backoff_doubles_and_resets() {
        let mut bo = ReconnectBackoff::default();
        assert_eq!(bo.next_delay_with_jitter(0.0), Duration::from_millis(500));
        assert_eq!(bo.next_delay_with_jitter(0.0), Duration::from_secs(1));
        assert_eq!(bo.next_delay_with_jitter(0.0), Duration::from_secs(2));
        bo.reset();
        assert_eq!(bo.next_delay_with_jitter(0.0), Duration::from_millis(500));
    }

    #[test]
    fn reconnect_backoff_jitter_is_bounded_and_deterministic_with_factor() {
        let mut bo = ReconnectBackoff::new(Duration::from_millis(500), Duration::from_secs(30));
        // -20% of 500ms would be 400ms, but the floor is `initial`.
        assert_eq!(bo.next_delay_with_jitter(-0.2), Duration::from_millis(500));
        // +20% of 1s.
        assert_eq!(bo.next_delay_with_jitter(0.2), Duration::from_millis(1200));
        // Out-of-range factors are clamped to ±20%.
        assert_eq!(bo.next_delay_with_jitter(5.0), Duration::from_millis(2400));
        assert_eq!(bo.next_delay_with_jitter(f64::NAN), Duration::from_secs(4));
        for _ in 0..20 {
            let d = bo.next_delay_with_jitter(0.2);
            assert!(d <= Duration::from_secs(30));
        }
        bo.reset();
        for _ in 0..200 {
            let d = bo.next_delay();
            assert!(d >= Duration::from_millis(500) && d <= Duration::from_secs(30));
        }
        // Random jitter stays within ±20% of the nominal delay.
        for _ in 0..200 {
            let mut b = ReconnectBackoff::new(Duration::from_secs(1), Duration::from_secs(60));
            b.next_delay_with_jitter(0.0);
            let d = b.next_delay();
            assert!(d >= Duration::from_millis(1600) && d <= Duration::from_millis(2400));
        }
    }

    #[test]
    fn classifies_fatal_vs_transient_connection_errors() {
        for fatal in [
            "Connection refused, return code: `NotAuthorized`",
            "Connection refused, return code: `BadUserNamePassword`",
            "Connection refused, return code: `BadUserNameOrPassword`",
            "Connection refused, return code: `Banned`",
            "Connection refused, return code: `ClientIdentifierNotValid`",
            "Connection refused, return code: `UnsupportedProtocolVersion`",
            "Connection refused, return code: `RefusedProtocolVersion`",
            "ConnectionRefused(BadUserNamePassword)",
            "ConnectionRefused(NotAuthorized)",
            "I/O: invalid peer certificate: UnknownIssuer",
            "InvalidCertificate(CertificateExpired)",
            "InvalidCertificate(BadSignature)",
            "InvalidCertificate(NotValidForName)",
        ] {
            assert!(is_fatal_connection_error(fatal), "{fatal}");
        }
        for transient in [
            "I/O: Connection refused (os error 111)",
            "I/O: unexpected end of file",
            "Network timeout",
            "I/O: failed to lookup address information: Name or service not known",
            "Connection refused, return code: `ServiceUnavailable`",
            "Mqtt state: Io error: ConnectionReset",
        ] {
            assert!(!is_fatal_connection_error(transient), "{transient}");
        }
        let diag = fatal_diagnostic("Connection refused, return code: `BadUserNamePassword`");
        assert!(diag.contains("credentials"));
    }

    #[test]
    fn dedups_enabled_subscriptions_last_wins() {
        let mk = |id: &str, topic: &str, qos: u8, enabled: bool| SubscriptionSpec {
            id: id.to_string(),
            topic: topic.to_string(),
            qos,
            enabled,
            ..serde_json::from_str::<SubscriptionSpec>(
                r#"{"id":"x","topic":"x","qos":0,"enabled":true}"#,
            )
            .unwrap()
        };
        let specs = vec![
            mk("1", "a/#", 0, true),
            mk("2", "b/+", 1, true),
            mk("3", "a/#", 2, true),
            mk("4", "c", 0, false),
        ];
        let out = dedup_enabled_subscriptions(&specs);
        assert_eq!(out.len(), 2);
        assert_eq!(out[0].topic, "a/#");
        assert_eq!(out[0].qos, 2);
        assert_eq!(out[0].id, "3");
        assert_eq!(out[1].topic, "b/+");
    }

    #[tokio::test]
    async fn actor_enforces_prod_guard_end_to_end() {
        let cfg = sample_broker(BrokerEnvironment::Prod, false);
        let (tx, _rx) = mpsc::channel(16);
        let handle = MqttBrokerActor::spawn(cfg, tx);

        let err = handle
            .publish(sample_publish("prod/valve", "open", false, false))
            .await
            .unwrap_err();
        assert!(matches!(err, MoteError::ProdConfirmationRequired { .. }));

        let err_clear = handle
            .clear_retained("prod/valve".to_string(), false)
            .await
            .unwrap_err();
        assert!(matches!(err_clear, MoteError::ProdConfirmationRequired { .. }));

        handle.shutdown().await.unwrap();
    }

    #[test]
    fn prepares_publish_payload_in_raw_macro_and_hex_modes() {
        let mut seq = 1u64;

        let mut req_macro = sample_publish("t", r#"{"seq":{{seq}}}"#, false, true);
        req_macro.expand_macros = true;
        let out = prepare_publish_payload(&req_macro, &mut seq).unwrap();
        assert_eq!(out, br#"{"seq":1}"#);
        assert_eq!(seq, 2);

        let mut req_hex = sample_publish("t", "DE AD BE EF", false, true);
        req_hex.hex_mode = true;
        let out_hex = prepare_publish_payload(&req_hex, &mut seq).unwrap();
        assert_eq!(out_hex, vec![0xde, 0xad, 0xbe, 0xef]);
    }
}
