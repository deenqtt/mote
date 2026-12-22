pub mod config_store;
pub mod history_db;
pub mod mqttx_import;
pub mod secrets;

use thiserror::Error;

pub use config_store::{default_history_dir, ConfigStore};
pub use history_db::{HistoryDb, PruneStats, COMPRESSION_THRESHOLD_BYTES, WAL_SIZE_LIMIT_BYTES};
pub use mqttx_import::{
    import_mqttx_file, import_mqttx_into_stores, import_mqttx_str_into_stores, parse_mqttx_json,
    ImportReport, ImportedMqttx,
};
pub use secrets::{KeyringBackend, MemorySecretStore, SecretBackend, SecretStore};

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("Secret store error: {0}")]
    SecretStore(String),

    #[error("Compression error: {0}")]
    Compression(String),

    #[error("MQTTX import error: {0}")]
    Import(String),

    #[error("Unable to resolve user configuration directory")]
    ConfigDirUnavailable,
}
