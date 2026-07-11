//! # rsend-api
//!
//! Stable facade for CLI and UI: LAN sessions + chunked cloud relay.

mod client;
mod config;
mod factory;
mod relay;
mod server;

pub use client::{Peer, RsendClient};
pub use config::{default_device_name, default_save_dir, random_device_name, ClientConfig, ServerConfig};
pub use relay::{RelayBackend, RelayClient};
pub use rsend_core::relay::RoomId;
pub use rsend_services::relay::RelayTransferOpts;
pub use rsend_services::{
    mdns_browse, scan_subnet, AcceptGate, AcceptRequest, MdnsAdvertiser, MdnsPeer,
    ScanOptions, ScannedPeer,
};
pub use server::{RsendServer, ServerEvent};
