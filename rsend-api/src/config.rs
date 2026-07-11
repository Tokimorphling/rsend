//! Public configuration types for client / server facades.

use std::{net::SocketAddr, path::PathBuf, time::Duration};

use rsend_services::transfer::AcceptGate;

/// Receiver / listener configuration.
#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub bind: SocketAddr,
    pub save_dir: PathBuf,
    pub device_name: String,
    pub auto_accept: bool,
    pub auth_token: Option<String>,
    pub session_timeout: Duration,
    /// When auto_accept=false, wire a gate for CLI/UI prompts.
    pub accept_gate: Option<AcceptGate>,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: "0.0.0.0:51888".parse().expect("static addr"),
            save_dir: PathBuf::from("."),
            device_name: default_device_name(),
            auto_accept: true,
            auth_token: None,
            session_timeout: Duration::from_secs(600),
            accept_gate: None,
        }
    }
}

/// Sender configuration.
#[derive(Debug, Clone)]
pub struct ClientConfig {
    pub device_name: String,
    pub auth_token: Option<String>,
    pub connect_timeout: Duration,
    pub chunk_size: usize,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            device_name: default_device_name(),
            auth_token: None,
            connect_timeout: Duration::from_secs(15),
            chunk_size: 64 * 1024,
        }
    }
}

pub(crate) fn default_device_name() -> String {
    hostname::get()
        .ok()
        .and_then(|h| h.into_string().ok())
        .unwrap_or_else(|| "rsend".into())
}
