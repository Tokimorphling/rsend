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
            save_dir: default_save_dir(),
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

/// Human-readable **display** name for Hello / peer lists / mDNS TXT `device=…`.
///
/// This is **not** the system hostname and never writes to the OS. Prefer a
/// short read of the host label for convenience; otherwise a random codename.
pub fn default_device_name() -> String {
    if let Ok(h) = hostname::get() {
        if let Ok(s) = h.into_string() {
            // strip .local suffix for display only
            let s = s.trim().trim_end_matches(".local").trim_end_matches('.');
            if !s.is_empty() && s != "localhost" {
                return s.to_string();
            }
        }
    }
    random_device_name()
}

/// Fun, free-form display name (not a secret / not unique identity).
pub fn random_device_name() -> String {
    const ADJ: &[&str] = &[
        "Swift", "Quiet", "Bright", "Cosmic", "Lucky", "Nimble", "Coral", "Amber",
        "Misty", "Solar", "Velvet", "Rapid", "Gentle", "Bold", "Crystal", "Nova",
    ];
    const NOUN: &[&str] = &[
        "Otter", "Falcon", "Pixel", "Comet", "Maple", "River", "Panda", "Cedar",
        "Spark", "Cloud", "Lotus", "Fox", "Harbor", "Orbit", "Pebble", "Wave",
    ];
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    use std::time::{SystemTime, UNIX_EPOCH};
    let mut h = DefaultHasher::new();
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
        .hash(&mut h);
    std::process::id().hash(&mut h);
    let n = h.finish() as usize;
    format!(
        "{} {} {}",
        ADJ[n % ADJ.len()],
        NOUN[(n / ADJ.len()) % NOUN.len()],
        n % 90 + 10
    )
}

/// Cross-platform default receive directory (user Downloads).
///
/// Falls back to home, then a writable temp dir — never the process CWD, which
/// for packaged apps is often a read-only bundle path.
pub fn default_save_dir() -> PathBuf {
    if let Some(d) = dirs::download_dir() {
        return d;
    }
    if let Some(h) = dirs::home_dir() {
        let candidate = h.join("Downloads");
        if candidate.is_dir() || std::fs::create_dir_all(&candidate).is_ok() {
            return candidate;
        }
        return h;
    }
    std::env::temp_dir().join("rsend")
}
