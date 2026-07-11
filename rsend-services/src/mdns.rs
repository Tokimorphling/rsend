//! mDNS advertise / browse for LAN peers (`_rsend._tcp.local.`).
//!
//! Important: never advertise under the system hostname. Claiming the same
//! `*.local` host record as macOS Bonjour can trigger name conflicts and cause
//! the OS to rename LocalHostName (e.g. MacBook-Air → MacBook-Air-5).

use std::{
    collections::HashMap,
    net::IpAddr,
    time::{Duration, Instant},
};

use mdns_sd::{ServiceDaemon, ServiceEvent, ServiceInfo};

pub const SERVICE_TYPE: &str = "_rsend._tcp.local.";

#[derive(Debug, Clone)]
pub struct MdnsPeer {
    pub name: String,
    pub host: String,
    pub port: u16,
    pub addrs: Vec<IpAddr>,
}

/// Advertise this device until dropped.
pub struct MdnsAdvertiser {
    daemon: ServiceDaemon,
    fullname: String,
}

impl MdnsAdvertiser {
    pub fn start(instance: &str, port: u16, device_name: &str) -> anyhow::Result<Self> {
        let daemon = ServiceDaemon::new()?;
        // Unique rsend-only host label — must NOT equal the system LocalHostName.
        let host = unique_mdns_host();
        let instance = sanitize_instance(instance);
        let props = [("device", device_name)];
        let info = ServiceInfo::new(
            SERVICE_TYPE,
            // Service instance name (what browsers show); free-form-ish, keep simple.
            instance.as_str(),
            host.as_str(),
            "",
            port,
            &props[..],
        )?
        .enable_addr_auto();
        let fullname = info.get_fullname().to_string();
        daemon.register(info)?;
        Ok(Self { daemon, fullname })
    }
}

impl Drop for MdnsAdvertiser {
    fn drop(&mut self) {
        let _ = self.daemon.unregister(&self.fullname);
        let _ = self.daemon.shutdown();
    }
}

/// Browse for up to `duration`, return unique peers.
pub async fn browse(duration: Duration) -> anyhow::Result<Vec<MdnsPeer>> {
    tokio::task::spawn_blocking(move || {
        let daemon = ServiceDaemon::new()?;
        let receiver = daemon.browse(SERVICE_TYPE)?;
        let deadline = Instant::now() + duration;
        let mut found: HashMap<String, MdnsPeer> = HashMap::new();

        while Instant::now() < deadline {
            let left = deadline.saturating_duration_since(Instant::now());
            let wait = left.min(Duration::from_millis(250));
            match receiver.recv_timeout(wait) {
                Ok(ServiceEvent::ServiceResolved(info)) => {
                    let name = info
                        .get_property_val_str("device")
                        .map(|s| s.to_string())
                        .unwrap_or_else(|| info.get_fullname().to_string());
                    let host = info.get_hostname().trim_end_matches('.').to_string();
                    let port = info.get_port();
                    let addrs: Vec<IpAddr> = info.get_addresses().iter().copied().collect();
                    found.insert(
                        info.get_fullname().to_string(),
                        MdnsPeer {
                            name,
                            host,
                            port,
                            addrs,
                        },
                    );
                }
                Ok(ServiceEvent::SearchStopped(_)) => break,
                Ok(_) => {}
                Err(_) => {}
            }
        }
        let _ = daemon.stop_browse(SERVICE_TYPE);
        let _ = daemon.shutdown();
        Ok(found.into_values().collect())
    })
    .await?
}

fn unique_mdns_host() -> String {
    // e.g. rsend-a3f19c2b.local. — independent of system hostname
    let n = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
        ^ (std::process::id() as u128) << 32;
    format!("rsend-{:x}.local.", (n as u64) & 0xffff_ffff)
}

fn sanitize_instance(s: &str) -> String {
    let s: String = s
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '-'
            }
        })
        .collect();
    let s = s.trim_matches('-');
    if s.is_empty() {
        format!("rsend-{}", std::process::id())
    } else {
        s.to_string()
    }
}
