//! Manual LAN probe by IP range / CIDR-ish patterns.
//!
//! Examples:
//! - `192.168.1.0/24` → `.1` … `.254` on given port
//! - `10.0.0.1-10.0.0.50`
//! - single `192.168.1.20`

use std::{
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use futures::stream::{FuturesUnordered, StreamExt};
use tokio::net::TcpStream;

/// One responsive peer from a subnet scan.
#[derive(Debug, Clone)]
pub struct ScannedPeer {
    pub addr: SocketAddr,
    pub rtt: Duration,
}

/// Scan knobs.
#[derive(Debug, Clone)]
pub struct ScanOptions {
    pub port: u16,
    pub timeout: Duration,
    pub concurrency: usize,
}

impl Default for ScanOptions {
    fn default() -> Self {
        Self {
            port: 51888,
            timeout: Duration::from_millis(300),
            concurrency: 64,
        }
    }
}

/// Probe hosts; returns those accepting TCP on `opts.port`.
pub async fn scan_subnet(spec: &str, opts: ScanOptions) -> anyhow::Result<Vec<ScannedPeer>> {
    let hosts = expand_hosts(spec)?;
    let mut out = Vec::new();
    let mut futs = FuturesUnordered::new();
    let mut iter = hosts.into_iter();

    for _ in 0..opts.concurrency {
        if let Some(ip) = iter.next() {
            futs.push(probe(ip, opts.port, opts.timeout));
        }
    }

    while let Some(res) = futs.next().await {
        if let Some(peer) = res {
            out.push(peer);
        }
        if let Some(ip) = iter.next() {
            futs.push(probe(ip, opts.port, opts.timeout));
        }
    }

    out.sort_by_key(|p| p.addr);
    Ok(out)
}

async fn probe(ip: Ipv4Addr, port: u16, timeout: Duration) -> Option<ScannedPeer> {
    let addr = SocketAddr::from((ip, port));
    let start = std::time::Instant::now();
    match tokio::time::timeout(timeout, TcpStream::connect(addr)).await {
        Ok(Ok(_stream)) => Some(ScannedPeer {
            addr,
            rtt: start.elapsed(),
        }),
        _ => None,
    }
}

fn expand_hosts(spec: &str) -> anyhow::Result<Vec<Ipv4Addr>> {
    let spec = spec.trim();
    if let Some((base, bits)) = spec.split_once('/') {
        let base: Ipv4Addr = base.parse()?;
        let bits: u32 = bits.parse()?;
        if bits > 32 {
            anyhow::bail!("invalid prefix /{bits}");
        }
        let host_bits = 32 - bits;
        if host_bits > 16 {
            anyhow::bail!("prefix too wide (/{bits}); use /16 or narrower");
        }
        let ip = u32::from(base);
        let mask = if bits == 0 {
            0
        } else {
            u32::MAX << host_bits
        };
        let network = ip & mask;
        let broadcast = network | (!mask);
        let start = network + 1;
        let end = broadcast.saturating_sub(1);
        let mut v = Vec::with_capacity((end - start + 1) as usize);
        for x in start..=end {
            v.push(Ipv4Addr::from(x));
        }
        return Ok(v);
    }

    if let Some((a, b)) = spec.split_once('-') {
        let start: Ipv4Addr = a.trim().parse()?;
        let end: Ipv4Addr = b.trim().parse()?;
        let s = u32::from(start);
        let e = u32::from(end);
        if e < s {
            anyhow::bail!("range end < start");
        }
        if e - s > 65_536 {
            anyhow::bail!("range too large");
        }
        return Ok((s..=e).map(Ipv4Addr::from).collect());
    }

    Ok(vec![spec.parse()?])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expand_cidr24() {
        let hosts = expand_hosts("192.168.1.0/24").unwrap();
        assert_eq!(hosts.len(), 254);
        assert_eq!(hosts[0], Ipv4Addr::new(192, 168, 1, 1));
        assert_eq!(*hosts.last().unwrap(), Ipv4Addr::new(192, 168, 1, 254));
    }

    #[test]
    fn expand_range() {
        let hosts = expand_hosts("10.0.0.1-10.0.0.3").unwrap();
        assert_eq!(hosts.len(), 3);
    }
}
