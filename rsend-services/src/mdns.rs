//! mDNS advertise / browse for LAN peers (`_rsend._tcp.local.`).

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
        let host = hostname::get()
            .ok()
            .and_then(|h| h.into_string().ok())
            .unwrap_or_else(|| "rsend-host".into());
        let props = [("device", device_name)];
        let info = ServiceInfo::new(
            SERVICE_TYPE,
            instance,
            &format!("{host}.local."),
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
