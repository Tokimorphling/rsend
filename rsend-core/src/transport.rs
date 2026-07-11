//! Transport abstraction: LAN now, cloud relay later.
//!
//! Implementations live in `rsend-services`. This module only defines the contract
//! using RPITIT / `async fn` in traits (no `async_trait` crate).
//!
//! ## Key Components
//!
//! - [`Endpoint`]: where to dial
//! - [`Transport`]: listen + dial
//!
//! ## Usage
//!
//! ```ignore
//! let t = LanTcpTransport::new();
//! let listener = t.listen(&Endpoint::lan("0.0.0.0", 51888)).await?;
//! let conn = t.dial(&Endpoint::lan("192.168.1.10", 51888)).await?;
//! ```

use std::{future::Future, net::SocketAddr};

use crate::error::TransportError;

/// Destination for dial / bind description for listen.
#[derive(Debug, Clone)]
pub enum Endpoint {
    /// Direct LAN host:port.
    Lan { host: String, port: u16 },
    /// Future cloud relay (room-based rendezvous).
    Relay { url: String, room: String },
}

impl Endpoint {
    pub fn lan(host: impl Into<String>, port: u16) -> Self {
        Self::Lan {
            host: host.into(),
            port,
        }
    }

    pub fn as_socket_addr(&self) -> Result<SocketAddr, TransportError> {
        match self {
            Endpoint::Lan { host, port } => {
                let s = format!("{host}:{port}");
                s.parse()
                    .map_err(|e| TransportError::Connect(format!("bad addr {s}: {e}")))
            }
            Endpoint::Relay { url, room } => Err(TransportError::UnsupportedEndpoint(format!(
                "relay not implemented: {url} room={room}"
            ))),
        }
    }
}

/// Bidirectional byte stream used by the transfer codec.
///
/// Concrete transports yield Tokio TCP streams (or future QUIC/TLS wrappers).
pub trait IoConn: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}

impl<T> IoConn for T where T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}

/// Pluggable transport. Prefer associated types over `dyn` for the hot path.
///
/// # Design
///
/// - No `async_trait`: methods return `impl Future` via `async fn` in traits.
/// - `Send` bounds keep the Tokio multi-thread runtime happy for cross-platform CLI/UI.
pub trait Transport: Send + Sync {
    type Conn: IoConn + 'static;
    type Listener: AcceptConn<Conn = Self::Conn> + Send + 'static;

    fn listen(
        &self,
        endpoint: &Endpoint,
    ) -> impl Future<Output = Result<Self::Listener, TransportError>> + Send;

    fn dial(
        &self,
        endpoint: &Endpoint,
    ) -> impl Future<Output = Result<Self::Conn, TransportError>> + Send;
}

/// Accept loop handle produced by [`Transport::listen`].
pub trait AcceptConn: Send {
    type Conn: IoConn + 'static;

    fn accept(
        &self,
    ) -> impl Future<Output = Result<(Self::Conn, SocketAddr), TransportError>> + Send;
}
