use std::collections::HashMap;
use std::fs;
use std::path::Path;

use mote_core::types::{
    BrokerConfig, BrokerEnvironment, LastWillConfig, MqttVersion, ProtocolScheme, SubscriptionSpec,
};
use serde::de::{self, Deserializer};
use serde::Deserialize;
use uuid::Uuid;

use crate::{ConfigStore, SecretStore, StorageError};

/// Parsed MQTTX result: `(brokers, secret_pairs)` where each secret pair is `(secret_ref, password)`.
pub type ImportedMqttx = (Vec<BrokerConfig>, Vec<(String, String)>);

/// Summary returned by [`import_mqttx_into_stores`].
#[derive(Debug, Clone)]
pub struct ImportReport {
    pub brokers_imported: usize,
    pub subscriptions_imported: usize,
    pub secrets_migrated: usize,
    pub brokers: Vec<BrokerConfig>,
}

/// Parses an MQTTX JSON export string into `(Vec<BrokerConfig>, Vec<(secret_ref, password)>)`.
///
/// Supports both:
/// - SQLite backup JSON objects: `{ "connections": [...], "subscriptions": [...], "wills": [...] }`
/// - Direct MQTTX GUI array exports: `[ { ...connection, "subscriptions": [...] }, ... ]`
///
/// Handles both camelCase and snake_case field names as well as SQLite `0`/`1` booleans
/// and stringified numeric QoS/retain-handling values. Raw passwords are NEVER stored in
/// `BrokerConfig`; they are returned exclusively in the second tuple element for immediate
/// insertion into [`SecretStore`].
pub fn parse_mqttx_json(json: &str) -> Result<ImportedMqttx, StorageError> {
    let payload: RawMqttxExport =
        serde_json::from_str(json).map_err(|e| StorageError::Import(e.to_string()))?;

    let (raw_connections, top_subscriptions, top_wills) = match payload {
        RawMqttxExport::Object(obj) => (obj.connections, obj.subscriptions, obj.wills),
        RawMqttxExport::Array(conns) => (conns, Vec::new(), Vec::new()),
    };

    let mut subs_by_conn: HashMap<String, Vec<SubscriptionSpec>> = HashMap::new();
    for raw_sub in top_subscriptions {
        if let Some((conn_id, spec)) = convert_subscription(raw_sub) {
            subs_by_conn.entry(conn_id).or_default().push(spec);
        }
    }

    let mut wills_by_id: HashMap<String, LastWillConfig> = HashMap::new();
    for raw_will in top_wills {
        if let (Some(will_id), Some(will_cfg)) = (
            non_empty(raw_will.id.clone()),
            convert_will_entity(&raw_will),
        ) {
            wills_by_id.insert(will_id, will_cfg);
        }
    }

    let mut brokers = Vec::new();
    let mut secrets: Vec<(String, String)> = Vec::new();

    for raw in raw_connections {
        if raw.is_collection {
            continue;
        }

        let will = extract_will(&raw, &wills_by_id);

        let Some(host) = non_empty(raw.host) else {
            continue;
        };

        let id = non_empty(raw.id).unwrap_or_else(|| Uuid::new_v4().to_string());
        let name = non_empty(raw.name).unwrap_or_else(|| host.clone());
        let scheme = resolve_scheme(raw.protocol.as_deref(), raw.ssl);
        let port = raw.port.unwrap_or_else(|| default_port(scheme));
        let ws_path = non_empty(raw.path);

        let client_id = non_empty(raw.client_id)
            .unwrap_or_else(|| format!("mote-{}", &Uuid::new_v4().simple().to_string()[..8]));
        let username = non_empty(raw.username);

        let secret_ref = if let Some(password) = non_empty(raw.password) {
            let key = SecretStore::secret_ref_for_broker(&id);
            secrets.push((key.clone(), password));
            Some(key)
        } else {
            None
        };

        let mqtt_version = parse_mqtt_version(raw.mqtt_version.as_deref());
        let keep_alive_secs = raw.keepalive.unwrap_or(60);
        let clean_session = raw.clean.unwrap_or(true);
        let allow_insecure_tls = matches!(raw.reject_unauthorized, Some(false));

        let ca_cert_path = non_empty(raw.ca);
        let client_cert_path = non_empty(raw.cert);
        let client_key_path = non_empty(raw.key);

        // Merge top-level joined subscriptions + any inline subscriptions on the connection object
        let mut subscriptions = subs_by_conn.remove(&id).unwrap_or_default();
        for inline_sub in raw.subscriptions {
            if let Some((_, spec)) = convert_subscription(inline_sub) {
                subscriptions.push(spec);
            }
        }

        brokers.push(BrokerConfig {
            id,
            name,
            scheme,
            host,
            port,
            ws_path,
            client_id,
            username,
            secret_ref,
            mqtt_version,
            keep_alive_secs,
            clean_session,
            env: BrokerEnvironment::Dev,
            read_only: false,
            allow_insecure_tls,
            ca_cert_path,
            client_cert_path,
            client_key_path,
            pinned_cert_sha256: None,
            persist_history: false,
            will,
            subscriptions,
        });
    }

    Ok((brokers, secrets))
}

/// Reads an MQTTX export file from disk and parses it via [`parse_mqttx_json`].
pub fn import_mqttx_file(path: impl AsRef<Path>) -> Result<ImportedMqttx, StorageError> {
    let raw = fs::read_to_string(path)?;
    parse_mqttx_json(&raw)
}

/// Imports an MQTTX export JSON string directly into [`ConfigStore`] and [`SecretStore`],
/// storing passwords exclusively inside `secrets` and upserting broker profiles in `config`.
pub fn import_mqttx_str_into_stores(
    json: &str,
    config: &ConfigStore,
    secrets: &SecretStore,
) -> Result<ImportReport, StorageError> {
    let (imported_brokers, imported_secrets) = parse_mqttx_json(json)?;

    for (secret_ref, password) in &imported_secrets {
        secrets.set(secret_ref, password)?;
    }

    let mut existing = config.load_brokers()?;
    for broker in &imported_brokers {
        if let Some(slot) = existing.iter_mut().find(|b| b.id == broker.id) {
            *slot = broker.clone();
        } else {
            existing.push(broker.clone());
        }
    }
    config.save_brokers(&existing)?;

    let subscriptions_imported = imported_brokers
        .iter()
        .map(|b| b.subscriptions.len())
        .sum();

    Ok(ImportReport {
        brokers_imported: imported_brokers.len(),
        subscriptions_imported,
        secrets_migrated: imported_secrets.len(),
        brokers: imported_brokers,
    })
}

/// Imports an MQTTX export file directly into [`ConfigStore`] and [`SecretStore`],
/// storing passwords exclusively inside `secrets` and upserting broker profiles in `config`.
pub fn import_mqttx_into_stores(
    path: impl AsRef<Path>,
    config: &ConfigStore,
    secrets: &SecretStore,
) -> Result<ImportReport, StorageError> {
    let raw = fs::read_to_string(path)?;
    import_mqttx_str_into_stores(&raw, config, secrets)
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum RawMqttxExport {
    Object(RawMqttxBackupObject),
    Array(Vec<RawConnection>),
}

#[derive(Debug, Deserialize)]
struct RawMqttxBackupObject {
    #[serde(default)]
    connections: Vec<RawConnection>,
    #[serde(default)]
    subscriptions: Vec<RawSubscription>,
    #[serde(default)]
    wills: Vec<RawWill>,
}

#[derive(Debug, Deserialize)]
struct RawConnection {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(
        default,
        alias = "isCollection",
        alias = "is_collection",
        deserialize_with = "de_bool_flex"
    )]
    is_collection: bool,
    #[serde(default)]
    protocol: Option<String>,
    #[serde(default, deserialize_with = "de_bool_flex")]
    ssl: bool,
    #[serde(default)]
    host: Option<String>,
    #[serde(default, deserialize_with = "de_opt_u16_flex")]
    port: Option<u16>,
    #[serde(default, alias = "wsPath", alias = "ws_path")]
    path: Option<String>,
    #[serde(default, alias = "clientId", alias = "client_id")]
    client_id: Option<String>,
    #[serde(default)]
    username: Option<String>,
    #[serde(default)]
    password: Option<String>,
    #[serde(default, alias = "mqttVersion", alias = "mqtt_version")]
    mqtt_version: Option<String>,
    #[serde(
        default,
        alias = "keepAlive",
        alias = "keep_alive",
        deserialize_with = "de_opt_u16_flex"
    )]
    keepalive: Option<u16>,
    #[serde(
        default,
        alias = "cleanSession",
        alias = "clean_session",
        deserialize_with = "de_opt_bool_flex"
    )]
    clean: Option<bool>,
    #[serde(
        default,
        alias = "rejectUnauthorized",
        alias = "reject_unauthorized",
        deserialize_with = "de_opt_bool_flex"
    )]
    reject_unauthorized: Option<bool>,
    #[serde(default, alias = "caCert", alias = "ca_cert")]
    ca: Option<String>,
    #[serde(default, alias = "clientCert", alias = "client_cert")]
    cert: Option<String>,
    #[serde(default, alias = "clientKey", alias = "client_key")]
    key: Option<String>,
    #[serde(default, alias = "willId", alias = "will_id")]
    will_id: Option<String>,
    #[serde(default)]
    will: Option<RawWill>,
    #[serde(default, alias = "willTopic", alias = "will_topic", alias = "lastWillTopic")]
    will_topic: Option<String>,
    #[serde(
        default,
        alias = "willPayload",
        alias = "will_payload",
        alias = "lastWillPayload"
    )]
    will_payload: Option<String>,
    #[serde(
        default,
        alias = "willQos",
        alias = "will_qos",
        alias = "lastWillQos",
        deserialize_with = "de_opt_u8_flex"
    )]
    will_qos: Option<u8>,
    #[serde(
        default,
        alias = "willRetain",
        alias = "will_retain",
        alias = "lastWillRetain",
        deserialize_with = "de_opt_bool_flex"
    )]
    will_retain: Option<bool>,
    #[serde(default)]
    subscriptions: Vec<RawSubscription>,
}

#[derive(Debug, Deserialize)]
struct RawWill {
    #[serde(default)]
    id: Option<String>,
    #[serde(
        default,
        alias = "lastWillTopic",
        alias = "last_will_topic",
        alias = "willTopic",
        alias = "will_topic"
    )]
    topic: Option<String>,
    #[serde(
        default,
        alias = "lastWillPayload",
        alias = "last_will_payload",
        alias = "willPayload",
        alias = "will_payload"
    )]
    payload: Option<String>,
    #[serde(
        default,
        alias = "lastWillQos",
        alias = "last_will_qos",
        alias = "willQos",
        alias = "will_qos",
        deserialize_with = "de_opt_u8_flex"
    )]
    qos: Option<u8>,
    #[serde(
        default,
        alias = "lastWillRetain",
        alias = "last_will_retain",
        alias = "willRetain",
        alias = "will_retain",
        deserialize_with = "de_opt_bool_flex"
    )]
    retain: Option<bool>,
}

#[derive(Debug, Deserialize)]
struct RawSubscription {
    #[serde(default)]
    id: Option<String>,
    #[serde(default, alias = "connectionId", alias = "connection_id")]
    connection_id: Option<String>,
    #[serde(default)]
    topic: Option<String>,
    #[serde(default, deserialize_with = "de_u8_flex")]
    qos: u8,
    #[serde(
        default,
        alias = "noLocal",
        alias = "no_local",
        deserialize_with = "de_bool_flex"
    )]
    nl: bool,
    #[serde(
        default,
        alias = "retainAsPublished",
        alias = "retain_as_published",
        deserialize_with = "de_bool_flex"
    )]
    rap: bool,
    #[serde(
        default,
        alias = "retainHandling",
        alias = "retain_handling",
        deserialize_with = "de_u8_flex"
    )]
    rh: u8,
    #[serde(default, deserialize_with = "de_opt_bool_flex")]
    disabled: Option<bool>,
    #[serde(default, deserialize_with = "de_opt_bool_flex")]
    enabled: Option<bool>,
}

fn convert_subscription(raw: RawSubscription) -> Option<(String, SubscriptionSpec)> {
    let topic = non_empty(raw.topic)?;
    let conn_id = raw.connection_id.unwrap_or_default();
    let enabled = match (raw.disabled, raw.enabled) {
        (Some(disabled), _) => !disabled,
        (None, Some(enabled)) => enabled,
        (None, None) => true,
    };

    Some((
        conn_id,
        SubscriptionSpec {
            id: non_empty(raw.id).unwrap_or_else(|| Uuid::new_v4().to_string()),
            topic,
            qos: raw.qos.min(2),
            no_local: raw.nl,
            retain_as_published: raw.rap,
            retain_handling: raw.rh.min(2),
            enabled,
        },
    ))
}

fn convert_will_entity(raw: &RawWill) -> Option<LastWillConfig> {
    let topic = non_empty(raw.topic.clone())?;
    Some(LastWillConfig {
        topic,
        payload: raw.payload.clone().unwrap_or_default(),
        qos: raw.qos.unwrap_or(0).min(2),
        retain: raw.retain.unwrap_or(false),
    })
}

fn extract_will(
    raw: &RawConnection,
    wills_by_id: &HashMap<String, LastWillConfig>,
) -> Option<LastWillConfig> {
    if let Some(nested) = &raw.will {
        if let Some(cfg) = convert_will_entity(nested) {
            return Some(cfg);
        }
    }
    if let Some(topic) = non_empty(raw.will_topic.clone()) {
        return Some(LastWillConfig {
            topic,
            payload: raw.will_payload.clone().unwrap_or_default(),
            qos: raw.will_qos.unwrap_or(0).min(2),
            retain: raw.will_retain.unwrap_or(false),
        });
    }
    if let Some(will_id) = non_empty(raw.will_id.clone()) {
        return wills_by_id.get(&will_id).cloned();
    }
    None
}

fn resolve_scheme(protocol: Option<&str>, ssl: bool) -> ProtocolScheme {
    let proto = protocol.unwrap_or("").trim().to_ascii_lowercase();
    match proto.as_str() {
        "mqtts" | "ssl" | "tls" => ProtocolScheme::Mqtts,
        "wss" => ProtocolScheme::Wss,
        "ws" => {
            if ssl {
                ProtocolScheme::Wss
            } else {
                ProtocolScheme::Ws
            }
        }
        "mqtt" | "tcp" | "" => {
            if ssl {
                ProtocolScheme::Mqtts
            } else {
                ProtocolScheme::Mqtt
            }
        }
        _ => {
            if ssl {
                ProtocolScheme::Mqtts
            } else {
                ProtocolScheme::Mqtt
            }
        }
    }
}

fn default_port(scheme: ProtocolScheme) -> u16 {
    match scheme {
        ProtocolScheme::Mqtt => 1883,
        ProtocolScheme::Mqtts => 8883,
        ProtocolScheme::Ws => 8083,
        ProtocolScheme::Wss => 8084,
    }
}

fn parse_mqtt_version(version: Option<&str>) -> MqttVersion {
    match version.unwrap_or("").trim() {
        "3.1.1" | "3.1" | "4" => MqttVersion::V311,
        _ => MqttVersion::V50,
    }
}

fn non_empty(opt: Option<String>) -> Option<String> {
    opt.and_then(|s| {
        let trimmed = s.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    })
}

fn de_bool_flex<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(de_opt_bool_flex(deserializer)?.unwrap_or(false))
}

fn de_opt_bool_flex<'de, D>(deserializer: D) -> Result<Option<bool>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<serde_json::Value>::deserialize(deserializer)?;
    let parsed = match value {
        None | Some(serde_json::Value::Null) => None,
        Some(serde_json::Value::Bool(b)) => Some(b),
        Some(serde_json::Value::Number(n)) => {
            if let Some(i) = n.as_i64() {
                Some(i != 0)
            } else if let Some(u) = n.as_u64() {
                Some(u != 0)
            } else {
                Some(n.as_f64().unwrap_or(0.0) != 0.0)
            }
        }
        Some(serde_json::Value::String(s)) => match s.trim().to_ascii_lowercase().as_str() {
            "" => None,
            "true" | "1" | "yes" => Some(true),
            "false" | "0" | "no" => Some(false),
            other => {
                return Err(de::Error::custom(format!(
                    "invalid boolean value '{other}'"
                )));
            }
        },
        Some(other) => {
            return Err(de::Error::custom(format!(
                "expected bool/int/string, got {other}"
            )));
        }
    };
    Ok(parsed)
}

fn de_opt_u16_flex<'de, D>(deserializer: D) -> Result<Option<u16>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<serde_json::Value>::deserialize(deserializer)?;
    match value {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Number(n)) => {
            let num = n
                .as_u64()
                .ok_or_else(|| de::Error::custom("expected unsigned integer"))?;
            u16::try_from(num)
                .map(Some)
                .map_err(|_| de::Error::custom("u16 out of range"))
        }
        Some(serde_json::Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                trimmed
                    .parse::<u16>()
                    .map(Some)
                    .map_err(|e| de::Error::custom(format!("invalid u16 '{trimmed}': {e}")))
            }
        }
        Some(other) => Err(de::Error::custom(format!(
            "expected integer/string for u16, got {other}"
        ))),
    }
}

fn de_u8_flex<'de, D>(deserializer: D) -> Result<u8, D::Error>
where
    D: Deserializer<'de>,
{
    Ok(de_opt_u8_flex(deserializer)?.unwrap_or(0))
}

fn de_opt_u8_flex<'de, D>(deserializer: D) -> Result<Option<u8>, D::Error>
where
    D: Deserializer<'de>,
{
    let value = Option::<serde_json::Value>::deserialize(deserializer)?;
    match value {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Number(n)) => {
            let num = n
                .as_u64()
                .ok_or_else(|| de::Error::custom("expected unsigned integer"))?;
            u8::try_from(num)
                .map(Some)
                .map_err(|_| de::Error::custom("u8 out of range"))
        }
        Some(serde_json::Value::String(s)) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                trimmed
                    .parse::<u8>()
                    .map(Some)
                    .map_err(|e| de::Error::custom(format!("invalid u8 '{trimmed}': {e}")))
            }
        }
        Some(other) => Err(de::Error::custom(format!(
            "expected integer/string for u8, got {other}"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    struct TestDir(PathBuf);

    impl TestDir {
        fn new(label: &str) -> Self {
            let path = std::env::temp_dir().join(format!("mote-import-{label}-{}", Uuid::new_v4()));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn imports_mqttx_sqlite_backup_fixture_snake_and_camel_case() {
        // Mirrors real `~/.local/share/mqttx-connections-backup.json` shape:
        // int booleans (0/1), stringified qos/rh, snake_case connection_id/client_id,
        // camelCase mqttVersion/rejectUnauthorized, plus collection folder skipping.
        let fixture = r#"{
            "exportedFrom": "/home/user/.config/MQTTX/MQTTX.db",
            "connections": [
                {
                    "id": "folder-1",
                    "name": "Factory Folder",
                    "isCollection": 1,
                    "host": ""
                },
                {
                    "id": "conn-smartrack",
                    "name": "SmartRack IoT",
                    "isCollection": 0,
                    "protocol": "mqtt",
                    "ssl": 1,
                    "host": "10.8.1.84",
                    "port": 8883,
                    "path": "",
                    "client_id": "mqttx_smartrack_01",
                    "username": "iot_user",
                    "password": "super-secret-password",
                    "mqttVersion": "5.0",
                    "keepalive": 45,
                    "clean": 1,
                    "rejectUnauthorized": 0,
                    "ca": "/etc/ssl/certs/factory-ca.pem",
                    "cert": "",
                    "key": "",
                    "willTopic": "smartrack/client/lwt",
                    "willPayload": "{\"offline\":true}",
                    "willQos": 1,
                    "willRetain": 1
                },
                {
                    "id": "conn-ws",
                    "name": "Tekno WS",
                    "isCollection": 0,
                    "protocol": "ws",
                    "ssl": 1,
                    "host": "10.8.1.28",
                    "port": "8084",
                    "path": "/mqtt",
                    "clientId": "mqttx_tekno_ws",
                    "username": "",
                    "password": "",
                    "mqtt_version": "3.1.1",
                    "keepalive": 60,
                    "clean": 0,
                    "rejectUnauthorized": 1
                }
            ],
            "subscriptions": [
                {
                    "id": "sub-1",
                    "connection_id": "conn-smartrack",
                    "topic": "smartrack/+/telemetry",
                    "qos": "1",
                    "nl": 1,
                    "rap": 1,
                    "rh": "2",
                    "disabled": 0
                },
                {
                    "id": "sub-2",
                    "connectionId": "conn-smartrack",
                    "topic": "smartrack/debug/#",
                    "qos": 0,
                    "noLocal": false,
                    "retainAsPublished": false,
                    "retainHandling": 0,
                    "disabled": 1
                },
                {
                    "id": "sub-3",
                    "connection_id": "conn-ws",
                    "topic": "cnc/+/status",
                    "qos": "2",
                    "nl": 0,
                    "rap": 0,
                    "rh": "0",
                    "disabled": 0
                }
            ]
        }"#;

        let (brokers, secrets) = parse_mqttx_json(fixture).unwrap();
        assert_eq!(brokers.len(), 2);
        assert_eq!(secrets.len(), 1);

        let b0 = &brokers[0];
        assert_eq!(b0.id, "conn-smartrack");
        assert_eq!(b0.name, "SmartRack IoT");
        assert_eq!(b0.scheme, ProtocolScheme::Mqtts);
        assert_eq!(b0.host, "10.8.1.84");
        assert_eq!(b0.port, 8883);
        assert_eq!(b0.ws_path, None);
        assert_eq!(b0.client_id, "mqttx_smartrack_01");
        assert_eq!(b0.username.as_deref(), Some("iot_user"));
        assert_eq!(
            b0.secret_ref.as_deref(),
            Some("broker:conn-smartrack:password")
        );
        assert_eq!(b0.mqtt_version, MqttVersion::V50);
        assert_eq!(b0.keep_alive_secs, 45);
        assert!(b0.clean_session);
        assert!(b0.allow_insecure_tls);
        assert_eq!(
            b0.ca_cert_path.as_deref(),
            Some("/etc/ssl/certs/factory-ca.pem")
        );
        assert_eq!(b0.client_cert_path, None);

        let will = b0.will.as_ref().expect("LWT should be imported");
        assert_eq!(will.topic, "smartrack/client/lwt");
        assert_eq!(will.payload, r#"{"offline":true}"#);
        assert_eq!(will.qos, 1);
        assert!(will.retain);

        assert_eq!(b0.subscriptions.len(), 2);
        assert_eq!(b0.subscriptions[0].topic, "smartrack/+/telemetry");
        assert_eq!(b0.subscriptions[0].qos, 1);
        assert!(b0.subscriptions[0].no_local);
        assert!(b0.subscriptions[0].retain_as_published);
        assert_eq!(b0.subscriptions[0].retain_handling, 2);
        assert!(b0.subscriptions[0].enabled);

        assert_eq!(b0.subscriptions[1].topic, "smartrack/debug/#");
        assert!(!b0.subscriptions[1].enabled);

        assert_eq!(
            secrets[0],
            (
                "broker:conn-smartrack:password".to_string(),
                "super-secret-password".to_string()
            )
        );

        let b1 = &brokers[1];
        assert_eq!(b1.scheme, ProtocolScheme::Wss);
        assert_eq!(b1.port, 8084);
        assert_eq!(b1.ws_path.as_deref(), Some("/mqtt"));
        assert_eq!(b1.mqtt_version, MqttVersion::V311);
        assert!(!b1.clean_session);
        assert!(!b1.allow_insecure_tls);
        assert_eq!(b1.secret_ref, None);
        assert_eq!(b1.subscriptions.len(), 1);
        assert_eq!(b1.subscriptions[0].qos, 2);
    }

    #[test]
    fn imports_mqttx_array_format_with_nested_will_and_stores_secrets_safely() {
        let dir = TestDir::new("array-stores");
        let export_path = dir.0.join("mqttx-export.json");
        let fixture = r#"[
            {
                "id": "arr-1",
                "name": "Local Mosquitto",
                "protocol": "mqtt",
                "ssl": false,
                "host": "127.0.0.1",
                "port": 1883,
                "clientId": "mote-local",
                "username": "admin",
                "password": "top-secret-local-password",
                "mqttVersion": "5.0",
                "keepalive": 30,
                "clean": true,
                "will": {
                    "lastWillTopic": "clients/mote-local/status",
                    "lastWillPayload": "dead",
                    "lastWillQos": 1,
                    "lastWillRetain": true
                },
                "subscriptions": [
                    {
                        "id": "inline-sub-1",
                        "topic": "sensors/#",
                        "qos": 0,
                        "disabled": false
                    }
                ]
            }
        ]"#;
        fs::write(&export_path, fixture).unwrap();

        let config = ConfigStore::new(dir.0.join("cfg")).unwrap();
        let secrets = SecretStore::in_memory();

        let report = import_mqttx_into_stores(&export_path, &config, &secrets).unwrap();
        assert_eq!(report.brokers_imported, 1);
        assert_eq!(report.subscriptions_imported, 1);
        assert_eq!(report.secrets_migrated, 1);

        // Password is in SecretStore, NOT in brokers.json on disk
        let raw_disk = fs::read_to_string(dir.0.join("cfg/brokers.json")).unwrap();
        assert!(!raw_disk.contains("top-secret-local-password"));

        let stored_pw = secrets
            .get("broker:arr-1:password")
            .unwrap()
            .expect("secret must be stored");
        assert_eq!(stored_pw.as_str(), "top-secret-local-password");

        let loaded = config.load_brokers().unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].will.as_ref().unwrap().topic, "clients/mote-local/status");
        assert_eq!(loaded[0].subscriptions[0].topic, "sensors/#");
    }

    #[test]
    fn joins_top_level_wills_by_will_id_and_rejects_malformed_json() {
        let fixture = r#"{
            "connections": [
                {
                    "id": "c-will",
                    "name": "Will Broker",
                    "protocol": "mqtt",
                    "host": "broker.internal",
                    "port": 1883,
                    "willId": "w-1"
                }
            ],
            "wills": [
                {
                    "id": "w-1",
                    "lastWillTopic": "devices/c-will/state",
                    "lastWillPayload": "offline",
                    "lastWillQos": "1",
                    "lastWillRetain": 1
                }
            ]
        }"#;

        let (brokers, secrets) = parse_mqttx_json(fixture).unwrap();
        assert_eq!(brokers.len(), 1);
        assert!(secrets.is_empty());
        let will = brokers[0].will.as_ref().expect("will should join by willId");
        assert_eq!(will.topic, "devices/c-will/state");
        assert_eq!(will.payload, "offline");
        assert_eq!(will.qos, 1);
        assert!(will.retain);

        assert!(parse_mqttx_json("not valid json").is_err());
    }

    #[test]
    fn real_local_mqttx_backup_smoke_if_present() {
        let Some(home) = std::env::var_os("HOME") else {
            return;
        };
        let backup = PathBuf::from(home).join(".local/share/mqttx-connections-backup.json");
        if !backup.exists() {
            return;
        }
        let (brokers, secrets) = import_mqttx_file(&backup).unwrap();
        assert!(!brokers.is_empty());
        for (secret_ref, pw) in &secrets {
            assert!(!pw.is_empty());
            assert!(brokers
                .iter()
                .any(|b| b.secret_ref.as_deref() == Some(secret_ref.as_str())));
        }
    }
}
