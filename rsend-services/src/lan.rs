//! LAN TCP transport (Tokio).

use std::net::SocketAddr;

use rsend_core::{
    error::TransportError,
    transport::{AcceptConn, Endpoint, Transport},
};
use tokio::net::{TcpListener, TcpStream};

/// Plain TCP transport for local network transfer.
#[derive(Debug, Default, Clone, Copy)]
pub struct LanTcpTransport;

impl LanTcpTransport {
    pub fn new() -> Self {
        Self
    }
}

impl Transport for LanTcpTransport {
    type Conn = TcpStream;
    type Listener = LanTcpListener;

    async fn listen(&self, endpoint: &Endpoint) -> Result<Self::Listener, TransportError> {
        let addr = endpoint.as_socket_addr()?;
        let listener = TcpListener::bind(addr)
            .await
            .map_err(|e| TransportError::Listen(e.to_string()))?;
        Ok(LanTcpListener { inner: listener })
    }

    async fn dial(&self, endpoint: &Endpoint) -> Result<Self::Conn, TransportError> {
        let addr = endpoint.as_socket_addr()?;
        TcpStream::connect(addr)
            .await
            .map_err(|e| TransportError::Connect(e.to_string()))
    }
}

/// Tokio [`TcpListener`] wrapper implementing [`AcceptConn`].
pub struct LanTcpListener {
    inner: TcpListener,
}

impl LanTcpListener {
    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.inner.local_addr()
    }
}

impl AcceptConn for LanTcpListener {
    type Conn = TcpStream;

    async fn accept(&self) -> Result<(Self::Conn, SocketAddr), TransportError> {
        self.inner
            .accept()
            .await
            .map_err(TransportError::Io)
    }
}
