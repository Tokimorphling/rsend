//! Typed context keys inserted by outer service layers.
//!
//! Application crates define the `certain_map` map; this module only provides keys.

use std::net::SocketAddr;

use uuid::Uuid;

/// Peer socket address observed at accept / dial time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerAddr(pub SocketAddr);

/// Logical session identifier negotiated during Hello.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SessionId(pub Uuid);

impl SessionId {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl Default for SessionId {
    fn default() -> Self {
        Self::new()
    }
}

/// Human-readable device name advertised in Hello.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceName(pub String);

impl DeviceName {
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }
}
