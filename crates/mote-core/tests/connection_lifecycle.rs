use mote_core::client::{BrokerEvent, MqttBrokerActor};
use mote_core::types::{
    BrokerConfig, BrokerEnvironment, ConnectionStatus, MqttVersion, ProtocolScheme,
    SubscriptionSpec,
};
use std::io::{ErrorKind, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

// ============================================================================
// Lightweight in-process MQTT 3.1.1 TCP test server (zero external deps)
// ============================================================================

#[derive(Debug, Clone)]
struct RecordedConn {
    conn_index: usize,
    saw_disconnect: bool,
    closed: bool,
    subscribes: Vec<(String, u8)>,
}

#[derive(Debug, Clone)]
enum ServerBehavior {
    /// Normal MQTT 3.1.1 server replying `CONNACK(0x00)` and `SUBACK`.
    Normal,
    /// Reply `CONNACK(return_code)` and close immediately.
    RejectConnAck(u8),
    /// On connection #0, wait until `drop_after_subscribes` topic filters have been
    /// subscribed, then abruptly drop the TCP socket; accept subsequent reconnects normally.
    DropFirstAfterSubscribes(usize),
    /// After `CONNACK(0x00)`, immediately blast `count` QoS 0 PUBLISH packets.
    BlastPublishes { topic: String, count: usize },
}

struct MockMqttServer {
    port: u16,
    stop: Arc<AtomicBool>,
    total_connections: Arc<AtomicUsize>,
    active_connections: Arc<AtomicUsize>,
    max_concurrent_connections: Arc<AtomicUsize>,
    records: Arc<Mutex<Vec<RecordedConn>>>,
}

impl MockMqttServer {
    fn start(behavior: ServerBehavior) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind ephemeral port");
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let total_connections = Arc::new(AtomicUsize::new(0));
        let active_connections = Arc::new(AtomicUsize::new(0));
        let max_concurrent_connections = Arc::new(AtomicUsize::new(0));
        let records = Arc::new(Mutex::new(Vec::<RecordedConn>::new()));

        let stop_c = Arc::clone(&stop);
        let total_c = Arc::clone(&total_connections);
        let active_c = Arc::clone(&active_connections);
        let max_c = Arc::clone(&max_concurrent_connections);
        let records_c = Arc::clone(&records);

        std::thread::spawn(move || {
            while !stop_c.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _addr)) => {
                        let conn_idx = total_c.fetch_add(1, Ordering::SeqCst);
                        let now_active = active_c.fetch_add(1, Ordering::SeqCst) + 1;
                        max_c.fetch_max(now_active, Ordering::SeqCst);

                        {
                            let mut guard = records_c.lock().unwrap();
                            guard.push(RecordedConn {
                                conn_index: conn_idx,
                                saw_disconnect: false,
                                closed: false,
                                subscribes: Vec::new(),
                            });
                        }

                        let stop_h = Arc::clone(&stop_c);
                        let active_h = Arc::clone(&active_c);
                        let records_h = Arc::clone(&records_c);
                        let beh = behavior.clone();

                        std::thread::spawn(move || {
                            handle_mqtt_client(stream, conn_idx, beh, &stop_h, &records_h);
                            active_h.fetch_sub(1, Ordering::SeqCst);
                            let mut guard = records_h.lock().unwrap();
                            if let Some(rec) = guard.iter_mut().find(|r| r.conn_index == conn_idx) {
                                rec.closed = true;
                            }
                        });
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            port,
            stop,
            total_connections,
            active_connections,
            max_concurrent_connections,
            records,
        }
    }

    fn total_connections(&self) -> usize {
        self.total_connections.load(Ordering::SeqCst)
    }

    fn active_connections(&self) -> usize {
        self.active_connections.load(Ordering::SeqCst)
    }

    fn max_concurrent_connections(&self) -> usize {
        self.max_concurrent_connections.load(Ordering::SeqCst)
    }

    fn snapshot_records(&self) -> Vec<RecordedConn> {
        self.records.lock().unwrap().clone()
    }
}

impl Drop for MockMqttServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
    }
}

/// Read one MQTT fixed header + payload. Returns `Ok(None)` on EOF/timeout when stopped.
fn read_mqtt_packet(
    stream: &mut TcpStream,
    stop: &AtomicBool,
) -> std::io::Result<Option<(u8, Vec<u8>)>> {
    let mut header = [0u8; 1];
    loop {
        if stop.load(Ordering::Relaxed) {
            return Ok(None);
        }
        match stream.read(&mut header) {
            Ok(0) => return Ok(None),
            Ok(_) => break,
            Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => continue,
            Err(e) => return Err(e),
        }
    }

    // Variable-byte remaining length (MQTT §2.2.3)
    let mut multiplier: usize = 1;
    let mut remaining_len: usize = 0;
    loop {
        let mut b = [0u8; 1];
        stream.read_exact(&mut b)?;
        remaining_len += ((b[0] & 0x7F) as usize) * multiplier;
        if (b[0] & 0x80) == 0 {
            break;
        }
        multiplier *= 128;
    }

    let mut payload = vec![0u8; remaining_len];
    if remaining_len > 0 {
        stream.read_exact(&mut payload)?;
    }
    Ok(Some((header[0], payload)))
}

fn handle_mqtt_client(
    mut stream: TcpStream,
    conn_idx: usize,
    behavior: ServerBehavior,
    stop: &AtomicBool,
    records: &Arc<Mutex<Vec<RecordedConn>>>,
) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_millis(50)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));

    let mut sub_count_this_conn = 0usize;

    while let Ok(Some((first_byte, payload))) = read_mqtt_packet(&mut stream, stop) {
        let packet_type = first_byte >> 4;
        match packet_type {
            // CONNECT
            1 => {
                let return_code = match &behavior {
                    ServerBehavior::RejectConnAck(rc) => *rc,
                    _ => 0x00,
                };
                if stream.write_all(&[0x20, 0x02, 0x00, return_code]).is_err() {
                    break;
                }
                let _ = stream.flush();

                if matches!(behavior, ServerBehavior::RejectConnAck(_)) {
                    break;
                }

                if let ServerBehavior::BlastPublishes { topic, count } = &behavior {
                    let topic_bytes = topic.as_bytes();
                    for i in 0..*count {
                        let body = format!("{{\"seq\":{i}}}");
                        let rem = 2 + topic_bytes.len() + body.len();
                        assert!(rem < 128);
                        let mut pkt = Vec::with_capacity(2 + rem);
                        pkt.push(0x30); // PUBLISH QoS 0
                        pkt.push(rem as u8);
                        pkt.extend_from_slice(&(topic_bytes.len() as u16).to_be_bytes());
                        pkt.extend_from_slice(topic_bytes);
                        pkt.extend_from_slice(body.as_bytes());
                        if stream.write_all(&pkt).is_err() {
                            return;
                        }
                    }
                    let _ = stream.flush();
                }
            }
            // SUBSCRIBE
            8 => {
                if payload.len() < 2 {
                    break;
                }
                let pkt_id = [payload[0], payload[1]];
                let mut pos = 2usize;
                let mut granted = Vec::new();
                let mut parsed_subs = Vec::new();
                while pos + 2 <= payload.len() {
                    let tlen = u16::from_be_bytes([payload[pos], payload[pos + 1]]) as usize;
                    pos += 2;
                    if pos + tlen + 1 > payload.len() {
                        break;
                    }
                    let topic = String::from_utf8_lossy(&payload[pos..pos + tlen]).into_owned();
                    pos += tlen;
                    let qos = payload[pos] & 0x03;
                    pos += 1;
                    granted.push(qos);
                    parsed_subs.push((topic, qos));
                }

                sub_count_this_conn += parsed_subs.len();
                {
                    let mut guard = records.lock().unwrap();
                    if let Some(rec) = guard.iter_mut().find(|r| r.conn_index == conn_idx) {
                        rec.subscribes.extend(parsed_subs);
                    }
                }

                let mut suback = Vec::with_capacity(4 + granted.len());
                suback.push(0x90);
                suback.push((2 + granted.len()) as u8);
                suback.extend_from_slice(&pkt_id);
                suback.extend_from_slice(&granted);
                if stream.write_all(&suback).is_err() {
                    break;
                }
                let _ = stream.flush();

                if let ServerBehavior::DropFirstAfterSubscribes(n) = behavior {
                    if conn_idx == 0 && sub_count_this_conn >= n {
                        // Simulate abrupt broker drop (no DISCONNECT).
                        break;
                    }
                }
            }
            // PINGREQ
            12 => {
                if stream.write_all(&[0xD0, 0x00]).is_err() {
                    break;
                }
                let _ = stream.flush();
            }
            // DISCONNECT (exact MQTT 3.1.1 packet `0xE0 0x00`)
            14 => {
                if first_byte == 0xE0 && payload.is_empty() {
                    let mut guard = records.lock().unwrap();
                    if let Some(rec) = guard.iter_mut().find(|r| r.conn_index == conn_idx) {
                        rec.saw_disconnect = true;
                    }
                }
                break;
            }
            _ => {}
        }
    }
}

// ============================================================================
// Lightweight in-process self-signed TLS server (for cert rejection test)
// ============================================================================

// Self-signed EC P-256 certificate for CN=localhost (SAN: DNS:localhost, IP:127.0.0.1),
// intentionally NOT trusted by system root CAs.
const SELF_SIGNED_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBnDCCAUGgAwIBAgIUI4jRMi8IxU4qhRPv+PsHwjyO6NAwCgYIKoZIzj0EAwIw
FDESMBAGA1UEAwwJbG9jYWxob3N0MCAXDTI2MTIyMzAxNTgxMFoYDzIxMjYxMTI5
MDE1ODEwWjAUMRIwEAYDVQQDDAlsb2NhbGhvc3QwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAAQCjSHkczVyAaO0eb+RCE/mfR6LKFyGIaM5xMkl/lexLg5s9iD/ssyz
65h7qjhv81Wq+lNQT87vIEsxc5U1J6HNo28wbTAdBgNVHQ4EFgQUl8bEuq2+0yU7
e90MvHCa3jFV/BkwHwYDVR0jBBgwFoAUl8bEuq2+0yU7e90MvHCa3jFV/BkwDwYD
VR0TAQH/BAUwAwEB/zAaBgNVHREEEzARgglsb2NhbGhvc3SHBH8AAAEwCgYIKoZI
zj0EAwIDSQAwRgIhAKhq/k+6bNlbFJR4wlvjfXMQbT/kmhE4XHPNf0PIyfByAiEA
oygFZpg3uyhqHf7Ajb5kB4Nytw/8CVKiVyCiwdebIL4=
-----END CERTIFICATE-----";

const SELF_SIGNED_KEY_PEM: &str = "\
-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgR9BWV10wOw5zG2vX
DLyC7C9LSnci6WCr8cuyrBikvDChRANCAAQCjSHkczVyAaO0eb+RCE/mfR6LKFyG
IaM5xMkl/lexLg5s9iD/ssyz65h7qjhv81Wq+lNQT87vIEsxc5U1J6HN
-----END PRIVATE KEY-----";

fn decode_pem_block(pem: &str) -> Vec<u8> {
    use base64::Engine as _;
    let b64: String = pem
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with("-----"))
        .collect();
    base64::engine::general_purpose::STANDARD
        .decode(b64.as_bytes())
        .expect("valid embedded test PEM")
}

struct MockSelfSignedTlsServer {
    port: u16,
    stop: Arc<AtomicBool>,
    total_connections: Arc<AtomicUsize>,
}

impl MockSelfSignedTlsServer {
    fn start() -> Self {
        use rumqttc::tokio_rustls::rustls as tls;
        let cert_der =
            tls::pki_types::CertificateDer::from(decode_pem_block(SELF_SIGNED_CERT_PEM));
        let key_der = tls::pki_types::PrivateKeyDer::Pkcs8(
            tls::pki_types::PrivatePkcs8KeyDer::from(decode_pem_block(SELF_SIGNED_KEY_PEM)),
        );

        #[allow(deprecated)]
        let provider = Arc::new(tls::crypto::ring::default_provider());
        let server_cfg = Arc::new(
            tls::ServerConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .expect("valid TLS versions")
                .with_no_client_auth()
                .with_single_cert(vec![cert_der], key_der)
                .expect("valid self-signed server cert"),
        );

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind tls port");
        let port = listener.local_addr().unwrap().port();
        listener.set_nonblocking(true).unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let total_connections = Arc::new(AtomicUsize::new(0));
        let stop_c = Arc::clone(&stop);
        let total_c = Arc::clone(&total_connections);

        std::thread::spawn(move || {
            while !stop_c.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        total_c.fetch_add(1, Ordering::SeqCst);
                        let cfg = Arc::clone(&server_cfg);
                        std::thread::spawn(move || {
                            let _ = stream.set_nonblocking(false);
                            let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                            let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));
                            if let Ok(mut conn) =
                                rumqttc::tokio_rustls::rustls::ServerConnection::new(cfg)
                            {
                                let _ = conn.complete_io(&mut stream);
                            }
                        });
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            port,
            stop,
            total_connections,
        }
    }

    fn total_connections(&self) -> usize {
        self.total_connections.load(Ordering::SeqCst)
    }
}

impl Drop for MockSelfSignedTlsServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
    }
}

// ============================================================================
// Helpers
// ============================================================================

fn test_config(port: u16, scheme: ProtocolScheme, host: &str) -> BrokerConfig {
    BrokerConfig {
        id: format!("test-broker-{port}"),
        name: "Test Broker".to_string(),
        scheme,
        host: host.to_string(),
        port,
        ws_path: None,
        client_id: format!("mote-it-{port}"),
        username: None,
        secret_ref: None,
        mqtt_version: MqttVersion::V311,
        keep_alive_secs: 30,
        clean_session: true,
        env: BrokerEnvironment::Dev,
        read_only: false,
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

fn sub_spec(id: &str, topic: &str, qos: u8, enabled: bool) -> SubscriptionSpec {
    SubscriptionSpec {
        id: id.to_string(),
        topic: topic.to_string(),
        qos,
        no_local: false,
        retain_as_published: false,
        retain_handling: 0,
        enabled,
    }
}

async fn wait_for_status(
    rx: &mut mpsc::Receiver<BrokerEvent>,
    target: ConnectionStatus,
    timeout: Duration,
) -> Option<String> {
    let deadline = Instant::now() + timeout;
    loop {
        let remain = deadline.saturating_duration_since(Instant::now());
        if remain.is_zero() {
            panic!("timed out waiting for status {target:?}");
        }
        match tokio::time::timeout(remain, rx.recv()).await {
            Ok(Some(BrokerEvent::StatusChanged { status, detail, .. })) if status == target => {
                return detail;
            }
            Ok(Some(_)) => continue,
            Ok(None) => panic!("event channel closed while waiting for {target:?}"),
            Err(_) => panic!("timed out waiting for status {target:?}"),
        }
    }
}

async fn wait_until<F: Fn() -> bool>(cond: F, timeout: Duration, label: &str) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for condition: {label}");
}

// ============================================================================
// Integration tests
// ============================================================================

/// 1. Connect -> Disconnect sends real MQTT DISCONNECT packet (`0xE0 0x00`) before closing socket.
#[tokio::test]
async fn connect_then_disconnect_flushes_real_mqtt_disconnect_packet() {
    let server = MockMqttServer::start(ServerBehavior::Normal);
    let (tx, mut rx) = mpsc::channel(64);
    let handle = MqttBrokerActor::spawn(
        test_config(server.port, ProtocolScheme::Mqtt, "127.0.0.1"),
        tx,
    );

    handle.connect(None).await.unwrap();
    wait_for_status(&mut rx, ConnectionStatus::Connected, Duration::from_secs(3)).await;

    handle.disconnect().await.unwrap();
    wait_for_status(
        &mut rx,
        ConnectionStatus::Disconnected,
        Duration::from_secs(3),
    )
    .await;

    wait_until(
        || {
            server
                .snapshot_records()
                .first()
                .map(|r| r.closed)
                .unwrap_or(false)
        },
        Duration::from_secs(2),
        "server connection close",
    )
    .await;

    let recs = server.snapshot_records();
    assert_eq!(recs.len(), 1);
    assert!(
        recs[0].saw_disconnect,
        "expected server to receive MQTT DISCONNECT (0xE0 0x00) before TCP EOF"
    );

    handle.shutdown().await.unwrap();
}

/// 2. Double Connect cleanly disconnects first socket (zero duplicate active sockets).
#[tokio::test]
async fn double_connect_cleanly_disconnects_first_socket_without_duplicates() {
    let server = MockMqttServer::start(ServerBehavior::Normal);
    let (tx, mut rx) = mpsc::channel(64);
    let handle = MqttBrokerActor::spawn(
        test_config(server.port, ProtocolScheme::Mqtt, "127.0.0.1"),
        tx,
    );

    handle.connect(None).await.unwrap();
    wait_for_status(&mut rx, ConnectionStatus::Connected, Duration::from_secs(3)).await;

    // Second Connect while already connected must tear down connection #0 cleanly first.
    handle.connect(None).await.unwrap();
    wait_for_status(&mut rx, ConnectionStatus::Connected, Duration::from_secs(3)).await;

    wait_until(
        || {
            let recs = server.snapshot_records();
            recs.len() == 2 && recs[0].closed
        },
        Duration::from_secs(2),
        "first socket closed after repeat connect",
    )
    .await;

    let recs = server.snapshot_records();
    assert_eq!(recs.len(), 2);
    assert!(
        recs[0].saw_disconnect,
        "first connection must receive graceful DISCONNECT before second socket opens"
    );
    assert_eq!(server.active_connections(), 1, "only one active socket may remain");
    assert_eq!(
        server.max_concurrent_connections(),
        1,
        "sockets must never overlap on repeat Connect"
    );

    handle.shutdown().await.unwrap();
    wait_until(
        || server.active_connections() == 0,
        Duration::from_secs(2),
        "shutdown closes remaining socket",
    )
    .await;
    assert!(
        server.snapshot_records()[1].saw_disconnect,
        "shutdown must flush DISCONNECT on the active socket"
    );
}

/// 3. Broker drop transitions Connected -> Reconnecting -> Connected and re-subscribes once (deduped).
#[tokio::test]
async fn broker_drop_reconnects_and_resubscribes_deduplicated() {
    let server = MockMqttServer::start(ServerBehavior::DropFirstAfterSubscribes(2));
    let mut cfg = test_config(server.port, ProtocolScheme::Mqtt, "127.0.0.1");
    cfg.subscriptions = vec![
        sub_spec("s1", "factory/+/temp", 0, true),
        sub_spec("s2", "sensors/#", 0, true),
        // Duplicate topic (last wins -> QoS 1)
        sub_spec("s3", "factory/+/temp", 1, true),
        // Disabled subscription must never be sent
        sub_spec("s4", "disabled/#", 0, false),
    ];

    let (tx, mut rx) = mpsc::channel(64);
    let handle = MqttBrokerActor::spawn(cfg, tx);

    handle.connect(None).await.unwrap();
    wait_for_status(&mut rx, ConnectionStatus::Connected, Duration::from_secs(3)).await;
    wait_for_status(
        &mut rx,
        ConnectionStatus::Reconnecting,
        Duration::from_secs(3),
    )
    .await;
    wait_for_status(&mut rx, ConnectionStatus::Connected, Duration::from_secs(5)).await;

    wait_until(
        || {
            let recs = server.snapshot_records();
            recs.len() >= 2 && recs[1].subscribes.len() >= 2
        },
        Duration::from_secs(3),
        "reconnect subscribes",
    )
    .await;
    // Give any erroneous duplicate subscribe a brief moment to arrive if broken.
    tokio::time::sleep(Duration::from_millis(120)).await;

    let recs = server.snapshot_records();
    assert_eq!(recs.len(), 2, "expected initial connect + single reconnect");
    let expected = vec![
        ("factory/+/temp".to_string(), 1u8),
        ("sensors/#".to_string(), 0u8),
    ];
    assert_eq!(recs[0].subscribes, expected);
    assert_eq!(recs[1].subscribes, expected);

    handle.shutdown().await.unwrap();
}

/// 4a. CONNACK 0x04 (Bad User Name or Password) is FATAL -> Error status, zero reconnect spam, no secret leak.
#[tokio::test]
async fn connack_bad_credentials_is_fatal_and_stops_retrying() {
    assert_fatal_connack_rejection(0x04).await;
}

/// 4b. CONNACK 0x05 (Not Authorized) is FATAL -> Error status, zero reconnect spam, no secret leak.
#[tokio::test]
async fn connack_not_authorized_is_fatal_and_stops_retrying() {
    assert_fatal_connack_rejection(0x05).await;
}

async fn assert_fatal_connack_rejection(return_code: u8) {
    let server = MockMqttServer::start(ServerBehavior::RejectConnAck(return_code));
    let mut cfg = test_config(server.port, ProtocolScheme::Mqtt, "127.0.0.1");
    cfg.username = Some("operator".to_string());

    let (tx, mut rx) = mpsc::channel(64);
    let handle = MqttBrokerActor::spawn(cfg, tx);

    let secret = "super-secret-token-do-not-leak";
    handle.connect(Some(secret.to_string())).await.unwrap();

    let detail = wait_for_status(&mut rx, ConnectionStatus::Error, Duration::from_secs(3))
        .await
        .expect("fatal Error status must include diagnostic detail");
    assert!(
        !detail.contains(secret),
        "diagnostic detail must never contain password/token"
    );

    // Wait past initial backoff (500ms * 1.2 = 600ms) and verify zero reconnect attempts.
    let no_retry_window = Instant::now() + Duration::from_millis(1_100);
    while Instant::now() < no_retry_window {
        let remain = no_retry_window.saturating_duration_since(Instant::now());
        if let Ok(Some(BrokerEvent::StatusChanged { status, .. })) =
            tokio::time::timeout(remain, rx.recv()).await
        {
            assert_ne!(
                status,
                ConnectionStatus::Reconnecting,
                "fatal CONNACK 0x{return_code:02x} must never enter Reconnecting"
            );
        }
    }
    assert_eq!(
        server.total_connections(),
        1,
        "fatal CONNACK 0x{return_code:02x} must not spam reconnects"
    );

    handle.shutdown().await.unwrap();
}

/// 5. Untrusted self-signed TLS server is rejected as FATAL Error when `allow_insecure_tls == false`.
#[tokio::test]
async fn self_signed_tls_server_rejected_with_fatal_error_when_insecure_disabled() {
    let server = MockSelfSignedTlsServer::start();
    let mut cfg = test_config(server.port, ProtocolScheme::Mqtts, "localhost");
    cfg.allow_insecure_tls = false;

    let (tx, mut rx) = mpsc::channel(64);
    let handle = MqttBrokerActor::spawn(cfg, tx);

    handle.connect(None).await.unwrap();

    let detail = wait_for_status(&mut rx, ConnectionStatus::Error, Duration::from_secs(5))
        .await
        .expect("TLS rejection must include diagnostic detail");
    assert!(
        detail.to_ascii_lowercase().contains("tls")
            || detail.to_ascii_lowercase().contains("certificate"),
        "expected TLS/certificate diagnostic, got: {detail}"
    );

    // Ensure no reconnect storm after TLS certificate rejection.
    let no_retry_window = Instant::now() + Duration::from_millis(1_100);
    while Instant::now() < no_retry_window {
        let remain = no_retry_window.saturating_duration_since(Instant::now());
        if let Ok(Some(BrokerEvent::StatusChanged { status, .. })) =
            tokio::time::timeout(remain, rx.recv()).await
        {
            assert_ne!(
                status,
                ConnectionStatus::Reconnecting,
                "TLS cert failure must not enter Reconnecting"
            );
        }
    }
    assert_eq!(
        server.total_connections(),
        1,
        "TLS cert failure must not retry automatically"
    );

    handle.shutdown().await.unwrap();
}

/// 6. Backpressure accounting: dropped inbound publishes increment `BrokerHandle::dropped_inbound()`.
#[tokio::test]
async fn full_event_channel_increments_dropped_inbound_honestly() {
    let server = MockMqttServer::start(ServerBehavior::BlastPublishes {
        topic: "storm/tick".to_string(),
        count: 64,
    });
    // Tiny channel so backpressure triggers immediately once we stop draining.
    let (tx, mut rx) = mpsc::channel(2);
    let handle = MqttBrokerActor::spawn(
        test_config(server.port, ProtocolScheme::Mqtt, "127.0.0.1"),
        tx,
    );

    handle.connect(None).await.unwrap();
    wait_for_status(&mut rx, ConnectionStatus::Connected, Duration::from_secs(3)).await;

    // Deliberately do NOT drain `rx` while the 64 publishes arrive.
    wait_until(
        || handle.dropped_inbound() >= 10,
        Duration::from_secs(3),
        "dropped_inbound >= 10 under backpressure",
    )
    .await;

    assert!(handle.dropped_inbound() >= 10);
    // Drain so shutdown's Disconnected status can enqueue cleanly.
    drop(rx);
    handle.shutdown().await.unwrap();
}

/// 7. Optional real Mosquitto smoke test (runs automatically if `/usr/sbin/mosquitto` is installed).
#[tokio::test]
async fn optional_real_mosquitto_connect_and_graceful_disconnect() {
    let mosquitto_bin = std::path::Path::new("/usr/sbin/mosquitto");
    if !mosquitto_bin.exists() {
        return;
    }

    // Reserve a free local port, then hand it to an ephemeral mosquitto instance.
    let port = {
        let l = TcpListener::bind("127.0.0.1:0").expect("bind free port");
        l.local_addr().unwrap().port()
    };

    let conf_path = std::env::temp_dir().join(format!("mote-it-mosquitto-{port}.conf"));
    std::fs::write(
        &conf_path,
        format!("listener {port} 127.0.0.1\nallow_anonymous true\npersistence false\n"),
    )
    .expect("write mosquitto conf");

    struct ChildGuard {
        child: std::process::Child,
        conf: std::path::PathBuf,
    }
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
            let _ = std::fs::remove_file(&self.conf);
        }
    }

    let child = match std::process::Command::new(mosquitto_bin)
        .arg("-c")
        .arg(&conf_path)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
    {
        Ok(c) => c,
        Err(_) => {
            let _ = std::fs::remove_file(&conf_path);
            return;
        }
    };
    let _guard = ChildGuard {
        child,
        conf: conf_path,
    };

    // Wait for Mosquitto to start listening.
    wait_until(
        || TcpStream::connect(("127.0.0.1", port)).is_ok(),
        Duration::from_secs(3),
        "mosquitto listening",
    )
    .await;

    let (tx, mut rx) = mpsc::channel(64);
    let mut cfg = test_config(port, ProtocolScheme::Mqtt, "127.0.0.1");
    cfg.subscriptions = vec![sub_spec("s1", "mote/it/#", 1, true)];
    let handle = MqttBrokerActor::spawn(cfg, tx);

    handle.connect(None).await.unwrap();
    wait_for_status(&mut rx, ConnectionStatus::Connected, Duration::from_secs(3)).await;

    handle.disconnect().await.unwrap();
    wait_for_status(
        &mut rx,
        ConnectionStatus::Disconnected,
        Duration::from_secs(3),
    )
    .await;
    handle.shutdown().await.unwrap();
}
