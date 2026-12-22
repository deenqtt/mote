use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

use directories::BaseDirs;
use mote_core::types::{AppSettings, BrokerConfig, PublishPreset};
use serde::de::DeserializeOwned;
use serde::Serialize;
use uuid::Uuid;

use crate::StorageError;

const BROKERS_FILE: &str = "brokers.json";
const PRESETS_FILE: &str = "presets.json";
const SETTINGS_FILE: &str = "settings.json";

const DEFAULT_RING_MAX_MESSAGES: usize = 2_000;
const DEFAULT_RING_MAX_BYTES: usize = 32 * 1024 * 1024;

/// Resolves the default opt-in SQLite history directory (`~/.local/share/mote/history` on Linux).
pub fn default_history_dir() -> Result<PathBuf, StorageError> {
    let base = BaseDirs::new().ok_or(StorageError::ConfigDirUnavailable)?;
    let dir = base.data_local_dir().join("mote").join("history");
    ensure_private_dir(&dir)?;
    Ok(dir)
}

/// Atomic JSON configuration store for brokers, publish presets, and app settings.
///
/// Files are written via a sibling temporary file + `fsync` + atomic `rename`, with
/// `0600` permissions on Unix. Raw broker passwords are never persisted here — only
/// opaque keyring `secret_ref` identifiers.
#[derive(Debug, Clone)]
pub struct ConfigStore {
    base_dir: PathBuf,
}

impl ConfigStore {
    /// Opens the default configuration directory (`~/.config/mote/` on Linux).
    pub fn default_location() -> Result<Self, StorageError> {
        let base = BaseDirs::new().ok_or(StorageError::ConfigDirUnavailable)?;
        Self::new(base.config_dir().join("mote"))
    }

    /// Opens a configuration store backed by a custom directory (ideal for tests).
    pub fn new(base_dir: impl Into<PathBuf>) -> Result<Self, StorageError> {
        let base_dir = base_dir.into();
        ensure_private_dir(&base_dir)?;
        Ok(Self { base_dir })
    }

    pub fn base_dir(&self) -> &Path {
        &self.base_dir
    }

    pub fn load_brokers(&self) -> Result<Vec<BrokerConfig>, StorageError> {
        self.read_json_or_default(BROKERS_FILE)
    }

    pub fn save_brokers(&self, brokers: &[BrokerConfig]) -> Result<(), StorageError> {
        self.write_atomic_json(BROKERS_FILE, &brokers)
    }

    pub fn upsert_broker(&self, broker: BrokerConfig) -> Result<Vec<BrokerConfig>, StorageError> {
        let mut brokers = self.load_brokers()?;
        if let Some(existing) = brokers.iter_mut().find(|b| b.id == broker.id) {
            *existing = broker;
        } else {
            brokers.push(broker);
        }
        self.save_brokers(&brokers)?;
        Ok(brokers)
    }

    pub fn delete_broker(&self, broker_id: &str) -> Result<Vec<BrokerConfig>, StorageError> {
        let mut brokers = self.load_brokers()?;
        brokers.retain(|b| b.id != broker_id);
        self.save_brokers(&brokers)?;
        Ok(brokers)
    }

    pub fn load_presets(&self) -> Result<Vec<PublishPreset>, StorageError> {
        self.read_json_or_default(PRESETS_FILE)
    }

    pub fn save_presets(&self, presets: &[PublishPreset]) -> Result<(), StorageError> {
        self.write_atomic_json(PRESETS_FILE, &presets)
    }

    pub fn upsert_preset(&self, preset: PublishPreset) -> Result<Vec<PublishPreset>, StorageError> {
        let mut presets = self.load_presets()?;
        if let Some(existing) = presets.iter_mut().find(|p| p.id == preset.id) {
            *existing = preset;
        } else {
            presets.push(preset);
        }
        self.save_presets(&presets)?;
        Ok(presets)
    }

    pub fn delete_preset(&self, preset_id: &str) -> Result<Vec<PublishPreset>, StorageError> {
        let mut presets = self.load_presets()?;
        presets.retain(|p| p.id != preset_id);
        self.save_presets(&presets)?;
        Ok(presets)
    }

    pub fn load_settings(&self) -> Result<AppSettings, StorageError> {
        let path = self.base_dir.join(SETTINGS_FILE);
        match fs::read(&path) {
            Ok(bytes) => {
                let mut settings: AppSettings = serde_json::from_slice(&bytes)?;
                if settings.theme.is_empty() {
                    settings.theme = "dark".to_string();
                }
                if settings.ring_max_messages == 0 {
                    settings.ring_max_messages = DEFAULT_RING_MAX_MESSAGES;
                }
                if settings.ring_max_bytes == 0 {
                    settings.ring_max_bytes = DEFAULT_RING_MAX_BYTES;
                }
                Ok(settings)
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(default_app_settings()),
            Err(err) => Err(StorageError::Io(err)),
        }
    }

    pub fn save_settings(&self, settings: &AppSettings) -> Result<(), StorageError> {
        self.write_atomic_json(SETTINGS_FILE, settings)
    }

    fn read_json_or_default<T: DeserializeOwned + Default>(
        &self,
        filename: &str,
    ) -> Result<T, StorageError> {
        let path = self.base_dir.join(filename);
        match fs::read(&path) {
            Ok(bytes) => Ok(serde_json::from_slice(&bytes)?),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(T::default()),
            Err(err) => Err(StorageError::Io(err)),
        }
    }

    fn write_atomic_json<T: Serialize>(
        &self,
        filename: &str,
        value: &T,
    ) -> Result<(), StorageError> {
        ensure_private_dir(&self.base_dir)?;

        let payload = serde_json::to_vec_pretty(value)?;
        let target_path = self.base_dir.join(filename);
        let tmp_name = format!(".{filename}.{}.tmp", Uuid::new_v4());
        let tmp_path = self.base_dir.join(tmp_name);

        let write_result = (|| -> Result<(), StorageError> {
            let mut opts = OpenOptions::new();
            opts.write(true).create_new(true);

            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }

            let mut file = opts.open(&tmp_path)?;

            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&tmp_path, fs::Permissions::from_mode(0o600))?;
            }

            file.write_all(&payload)?;
            file.write_all(b"\n")?;
            file.sync_all()?;
            drop(file);

            fs::rename(&tmp_path, &target_path)?;
            Ok(())
        })();

        if write_result.is_err() {
            let _ = fs::remove_file(&tmp_path);
        }

        write_result
    }
}

pub fn default_app_settings() -> AppSettings {
    AppSettings {
        theme: "dark".to_string(),
        privacy_mode: false,
        active_broker_id: None,
        ring_max_messages: DEFAULT_RING_MAX_MESSAGES,
        ring_max_bytes: DEFAULT_RING_MAX_BYTES,
        extra: BTreeMap::new(),
    }
}

fn ensure_private_dir(dir: &Path) -> Result<(), StorageError> {
    if !dir.exists() {
        fs::create_dir_all(dir)?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(dir, fs::Permissions::from_mode(0o700));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use mote_core::types::{BrokerEnvironment, MqttVersion, ProtocolScheme, SubscriptionSpec};

    struct TestDir(PathBuf);

    impl TestDir {
        fn new(label: &str) -> Self {
            let path = std::env::temp_dir().join(format!("mote-storage-{label}-{}", Uuid::new_v4()));
            fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn sample_broker(id: &str, name: &str) -> BrokerConfig {
        BrokerConfig {
            id: id.to_string(),
            name: name.to_string(),
            scheme: ProtocolScheme::Mqtts,
            host: "10.8.1.84".to_string(),
            port: 8883,
            ws_path: None,
            client_id: "mote-test-01".to_string(),
            username: Some("operator".to_string()),
            secret_ref: Some(format!("broker:{id}:password")),
            mqtt_version: MqttVersion::V50,
            keep_alive_secs: 60,
            clean_session: true,
            env: BrokerEnvironment::Prod,
            read_only: false,
            allow_insecure_tls: false,
            ca_cert_path: None,
            client_cert_path: None,
            client_key_path: None,
            pinned_cert_sha256: None,
            persist_history: false,
            will: None,
            subscriptions: vec![SubscriptionSpec {
                id: "sub-1".to_string(),
                topic: "smartrack/#".to_string(),
                qos: 1,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
                enabled: true,
            }],
        }
    }

    #[test]
    fn atomic_config_roundtrip_and_unix_permissions() {
        let dir = TestDir::new("config-roundtrip");
        let store = ConfigStore::new(&dir.0).unwrap();

        assert!(store.load_brokers().unwrap().is_empty());
        assert!(store.load_presets().unwrap().is_empty());
        let defaults = store.load_settings().unwrap();
        assert_eq!(defaults.theme, "dark");
        assert_eq!(defaults.ring_max_messages, 2_000);
        assert_eq!(defaults.ring_max_bytes, 32 * 1024 * 1024);

        let broker = sample_broker("b-1", "SmartRack Prod");
        store.upsert_broker(broker.clone()).unwrap();

        let loaded = store.load_brokers().unwrap();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].name, "SmartRack Prod");
        assert_eq!(loaded[0].secret_ref.as_deref(), Some("broker:b-1:password"));

        // Verify no leftover temp files and strict 0600 mode on Unix
        let entries: Vec<String> = fs::read_dir(&dir.0)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(entries, vec!["brokers.json"]);

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let meta = fs::metadata(dir.0.join("brokers.json")).unwrap();
            assert_eq!(meta.permissions().mode() & 0o777, 0o600);
        }

        // Verify raw disk JSON contains no password field
        let raw = fs::read_to_string(dir.0.join("brokers.json")).unwrap();
        assert!(!raw.contains("\"password\""));

        // Upsert update + delete
        let mut updated = broker;
        updated.name = "SmartRack Updated".to_string();
        store.upsert_broker(updated).unwrap();
        assert_eq!(store.load_brokers().unwrap()[0].name, "SmartRack Updated");

        store.delete_broker("b-1").unwrap();
        assert!(store.load_brokers().unwrap().is_empty());
    }

    #[test]
    fn presets_and_settings_persistence() {
        let dir = TestDir::new("presets-settings");
        let store = ConfigStore::new(&dir.0).unwrap();

        let preset = PublishPreset {
            id: "p-1".to_string(),
            broker_id: "b-1".to_string(),
            name: "Ping".to_string(),
            topic: "smartrack/cmd/ping".to_string(),
            payload: r#"{"ts":{{timestamp}}}"#.to_string(),
            qos: 1,
            retain: false,
            hex_mode: false,
        };
        store.upsert_preset(preset).unwrap();
        assert_eq!(store.load_presets().unwrap().len(), 1);

        store.delete_preset("p-1").unwrap();
        assert!(store.load_presets().unwrap().is_empty());

        let mut settings = store.load_settings().unwrap();
        settings.theme = "light".to_string();
        settings.privacy_mode = true;
        settings.active_broker_id = Some("b-1".to_string());
        store.save_settings(&settings).unwrap();

        let loaded = store.load_settings().unwrap();
        assert_eq!(loaded.theme, "light");
        assert!(loaded.privacy_mode);
        assert_eq!(loaded.active_broker_id.as_deref(), Some("b-1"));
    }
}
