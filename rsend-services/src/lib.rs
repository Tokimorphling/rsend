//! # rsend-services
//!
//! Composable middleware, LAN transport, scan, and cloud chunk relay.

pub mod codec;
pub mod context;
pub mod lan;
pub mod mdns;
pub mod relay;
pub mod scan;
pub mod session;
pub mod timeout;
pub mod transfer;

pub use codec::FramedConn;
pub use context::ContextService;
pub use lan::LanTcpTransport;
pub use mdns::{browse as mdns_browse, MdnsAdvertiser, MdnsPeer};
pub use relay::{
    FileChunkStore, MemoryChunkStore, RelayReceiver, RelaySender, RelayTransferOpts,
};
pub use scan::{scan_subnet, ScanOptions, ScannedPeer};
pub use session::{ActiveSessionService, LocalDevice, PassiveSessionService};
pub use timeout::{Timeout, TimeoutService};
pub use transfer::{
    AcceptGate, AcceptRequest, IncomingOffer, ProgressBus, ReceiveOutcome, SessionSummary,
    TransferHandler, TransferHandlerConfig,
};
