//! # rsend-core
//!
//! Protocol, transport traits, relay chunk model, and shared types.
//! Tokio IO; RPITIT async traits (no `async_trait`).

pub mod context;
pub mod error;
pub mod protocol;
pub mod relay;
pub mod transport;
pub mod types;

pub use context::{DeviceName, PeerAddr, SessionId};
pub use error::{AnyError, AnyResult, ProtocolError, TransportError};
pub use protocol::{Frame, FrameType, Hello, ItemMeta, Offer, PROTOCOL_VERSION};
pub use relay::{Chunk, ChunkStore, RelayError, RoomId, RoomManifest};
pub use transport::{Endpoint, Transport};
pub use types::{Progress, RateMeter, TransferDirection, TransferId, TransferItemKind, TransferPhase};
