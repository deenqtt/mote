use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use tracing::warn;
use zeroize::Zeroizing;

use crate::StorageError;

pub const DEFAULT_KEYRING_SERVICE: &str = "dev.deenqtt.mote";

/// Pluggable backend for secret credential storage.
pub trait SecretBackend: Send + Sync {
    fn set_secret(&self, key: &str, value: &str) -> Result<(), StorageError>;
    fn get_secret(&self, key: &str) -> Result<Option<Zeroizing<String>>, StorageError>;
    fn delete_secret(&self, key: &str) -> Result<(), StorageError>;
}

/// OS-native keyring backend (`secret-service` / GNOME Keyring on Linux,
/// Keychain on macOS, Credential Manager on Windows).
#[derive(Debug, Clone)]
pub struct KeyringBackend {
    service: String,
}

impl KeyringBackend {
    pub fn new(service: impl Into<String>) -> Self {
        Self {
            service: service.into(),
        }
    }

    pub fn service(&self) -> &str {
        &self.service
    }
}

impl Default for KeyringBackend {
    fn default() -> Self {
        Self::new(DEFAULT_KEYRING_SERVICE)
    }
}

impl SecretBackend for KeyringBackend {
    fn set_secret(&self, key: &str, value: &str) -> Result<(), StorageError> {
        let entry = keyring::Entry::new(&self.service, key)
            .map_err(|e| StorageError::SecretStore(e.to_string()))?;
        entry
            .set_password(value)
            .map_err(|e| StorageError::SecretStore(e.to_string()))
    }

    fn get_secret(&self, key: &str) -> Result<Option<Zeroizing<String>>, StorageError> {
        let entry = keyring::Entry::new(&self.service, key)
            .map_err(|e| StorageError::SecretStore(e.to_string()))?;
        match entry.get_password() {
            Ok(secret) => Ok(Some(Zeroizing::new(secret))),
            Err(keyring::Error::NoEntry) => Ok(None),
            Err(err) => Err(StorageError::SecretStore(err.to_string())),
        }
    }

    fn delete_secret(&self, key: &str) -> Result<(), StorageError> {
        let entry = keyring::Entry::new(&self.service, key)
            .map_err(|e| StorageError::SecretStore(e.to_string()))?;
        match entry.delete_credential() {
            Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
            Err(err) => Err(StorageError::SecretStore(err.to_string())),
        }
    }
}

/// Thread-safe, zeroized in-memory secret store for headless CI/unit tests
/// and session-only fallback when no OS keyring daemon is reachable.
/// Never writes secrets to disk.
#[derive(Debug, Default)]
pub struct MemorySecretStore {
    entries: RwLock<HashMap<String, Zeroizing<String>>>,
}

impl MemorySecretStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.entries.read().map(|g| g.len()).unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl SecretBackend for MemorySecretStore {
    fn set_secret(&self, key: &str, value: &str) -> Result<(), StorageError> {
        let mut map = self
            .entries
            .write()
            .map_err(|_| StorageError::SecretStore("memory secret store lock poisoned".into()))?;
        map.insert(key.to_string(), Zeroizing::new(value.to_string()));
        Ok(())
    }

    fn get_secret(&self, key: &str) -> Result<Option<Zeroizing<String>>, StorageError> {
        let map = self
            .entries
            .read()
            .map_err(|_| StorageError::SecretStore("memory secret store lock poisoned".into()))?;
        Ok(map.get(key).cloned())
    }

    fn delete_secret(&self, key: &str) -> Result<(), StorageError> {
        let mut map = self
            .entries
            .write()
            .map_err(|_| StorageError::SecretStore("memory secret store lock poisoned".into()))?;
        map.remove(key);
        Ok(())
    }
}

/// High-level secret store handle safe to share across async tasks and Tauri state.
#[derive(Clone)]
pub struct SecretStore {
    backend: Arc<dyn SecretBackend>,
    ephemeral: bool,
}

impl std::fmt::Debug for SecretStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SecretStore").finish_non_exhaustive()
    }
}

impl SecretStore {
    /// Uses the OS keyring (`secret-service` / GNOME Keyring on Linux).
    pub fn os_keyring() -> Self {
        Self::with_service(DEFAULT_KEYRING_SERVICE)
    }

    /// Uses the OS keyring under a custom service identifier.
    pub fn with_service(service: impl Into<String>) -> Self {
        Self {
            backend: Arc::new(KeyringBackend::new(service)),
            ephemeral: false,
        }
    }

    /// Uses an in-memory zeroized backend (for tests and headless CI).
    pub fn in_memory() -> Self {
        Self {
            backend: Arc::new(MemorySecretStore::new()),
            ephemeral: true,
        }
    }

    /// Uses a custom `SecretBackend` implementation (assumed persistent).
    pub fn with_backend(backend: Arc<dyn SecretBackend>) -> Self {
        Self {
            backend,
            ephemeral: false,
        }
    }

    /// `true` when secrets live only in process memory (in-memory store or keyring
    /// fallback) and will be lost on exit; `false` when backed by the OS keyring.
    pub fn is_ephemeral(&self) -> bool {
        self.ephemeral
    }

    /// Probes the OS keyring; if unavailable (e.g., headless session with no D-Bus
    /// Secret Service), falls back to session-only `MemorySecretStore` (never plaintext disk).
    pub fn os_keyring_or_memory() -> Self {
        let keyring = KeyringBackend::default();
        match keyring.get_secret("__mote_probe__") {
            Ok(_) => Self {
                backend: Arc::new(keyring),
                ephemeral: false,
            },
            Err(err) => {
                warn!(
                    error = %err,
                    "OS keyring unavailable; falling back to session-only in-memory secret store"
                );
                Self::in_memory()
            }
        }
    }

    /// Canonical secret reference key for a broker's password.
    pub fn secret_ref_for_broker(broker_id: &str) -> String {
        format!("broker:{broker_id}:password")
    }

    pub fn set(&self, key: &str, value: &str) -> Result<(), StorageError> {
        self.backend.set_secret(key, value)
    }

    pub fn get(&self, key: &str) -> Result<Option<Zeroizing<String>>, StorageError> {
        self.backend.get_secret(key)
    }

    pub fn delete(&self, key: &str) -> Result<(), StorageError> {
        self.backend.delete_secret(key)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_secret_store_crud_and_zeroizing() {
        let store = SecretStore::in_memory();
        let key = SecretStore::secret_ref_for_broker("smartrack-1");
        assert_eq!(key, "broker:smartrack-1:password");

        assert!(store.get(&key).unwrap().is_none());

        store.set(&key, "s3cr3t-pass").unwrap();
        let fetched = store.get(&key).unwrap().expect("secret should exist");
        assert_eq!(fetched.as_str(), "s3cr3t-pass");

        store.set(&key, "rotated-pass").unwrap();
        let rotated = store
            .get(&key)
            .unwrap()
            .expect("updated secret should exist");
        assert_eq!(rotated.as_str(), "rotated-pass");

        store.delete(&key).unwrap();
        assert!(store.get(&key).unwrap().is_none());

        // Idempotent delete
        store.delete(&key).unwrap();
    }

    #[test]
    fn ephemeral_flag_reflects_backend() {
        assert!(SecretStore::in_memory().is_ephemeral());
        assert!(!SecretStore::os_keyring().is_ephemeral());
    }
}
