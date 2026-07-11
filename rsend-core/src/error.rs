//! Shared error types.
//!
//! Domain layers prefer typed enums; orchestration boundaries may use [`AnyError`].

use std::io;

/// Flexible boundary error (orchestration / CLI).
pub type AnyError = anyhow::Error;

/// Result alias defaulting to [`AnyError`].
pub type AnyResult<T, E = AnyError> = std::result::Result<T, E>;

/// Wire protocol failures.
#[derive(Debug, thiserror::Error)]
pub enum ProtocolError {
    #[error("invalid frame header")]
    InvalidHeader,
    #[error("unknown frame type: {0}")]
    UnknownFrameType(u8),
    #[error("payload too large: {0} bytes")]
    PayloadTooLarge(usize),
    #[error("decode error: {0}")]
    Decode(String),
    #[error("encode error: {0}")]
    Encode(String),
    #[error("protocol version mismatch: peer={peer}, local={local}")]
    VersionMismatch { peer: u16, local: u16 },
    #[error("unexpected frame: expected {expected:?}, got {got:?}")]
    UnexpectedFrame {
        expected: crate::protocol::FrameType,
        got: crate::protocol::FrameType,
    },
    #[error("io: {0}")]
    Io(#[from] io::Error),
}

/// Transport dial / listen failures.
#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    #[error("io: {0}")]
    Io(#[from] io::Error),
    #[error("connect failed: {0}")]
    Connect(String),
    #[error("listen failed: {0}")]
    Listen(String),
    #[error("unsupported endpoint: {0}")]
    UnsupportedEndpoint(String),
}
