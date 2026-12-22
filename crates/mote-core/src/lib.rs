pub mod client;
pub mod diff;
pub mod filter;
pub mod macros;
pub mod ring;
pub mod tree;
pub mod types;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum MoteError {
    #[error("broker is in read-only mode; publishing and clearing retained messages are blocked")]
    ReadOnlyBlocked,

    #[error("production broker safety guard: explicit confirmation required ({reason})")]
    ProdConfirmationRequired { reason: String },

    #[error("invalid topic '{topic}': {reason}")]
    InvalidTopic { topic: String, reason: String },

    #[error("invalid QoS level {0}: expected 0, 1, or 2")]
    InvalidQos(u8),

    #[error("invalid hex payload: {0}")]
    InvalidHexPayload(String),

    #[error("invalid filter expression '{expr}': {reason}")]
    InvalidFilter { expr: String, reason: String },

    #[error("TLS configuration error: {0}")]
    TlsConfig(String),

    #[error("connection error: {0}")]
    Connection(String),

    #[error("not connected to broker '{0}'")]
    NotConnected(String),

    #[error("channel closed: {0}")]
    ChannelClosed(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

pub type Result<T> = std::result::Result<T, MoteError>;
