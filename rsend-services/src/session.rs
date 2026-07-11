//! Session handshake middleware (Hello / HelloAck).
//!
//! Dialer uses [`ActiveSessionService`] (Hello first).
//! Listener uses [`PassiveSessionService`] (wait Hello, reply HelloAck once).

use rsend_core::{
    error::ProtocolError,
    protocol::{Frame, FrameType, Hello, PROTOCOL_VERSION},
};
use service_async::{
    layer::{layer_fn, FactoryLayer},
    AsyncMakeService, MakeService, Param, Service,
};
use tokio::io::{AsyncRead, AsyncWrite};
use uuid::Uuid;

use crate::codec::FramedConn;

/// Local device identity used during Hello.
#[derive(Debug, Clone)]
pub struct LocalDevice {
    pub name: String,
}

#[derive(Debug, thiserror::Error)]
pub enum SessionError<E> {
    #[error("protocol: {0}")]
    Protocol(#[from] ProtocolError),
    #[error("inner: {0:?}")]
    Inner(E),
}

/// Active (dialer) side: send Hello, wait HelloAck.
#[derive(Clone)]
pub struct ActiveSessionService<T> {
    pub device_name: String,
    pub inner: T,
}

impl<S, CX, T> Service<(S, CX)> for ActiveSessionService<T>
where
    S: AsyncRead + AsyncWrite + Unpin,
    T: Service<(S, CX)>,
{
    type Response = T::Response;
    type Error = SessionError<T::Error>;

    async fn call(&self, (stream, cx): (S, CX)) -> Result<Self::Response, Self::Error> {
        let mut framed = FramedConn::new(stream);
        let hello = Hello::local(self.device_name.clone());
        framed
            .write_frame(&Frame::encode_msg(FrameType::Hello, &hello)?)
            .await?;

        let ack_frame = framed.read_frame_ty(FrameType::HelloAck).await?;
        let peer: Hello = ack_frame.decode_as()?;
        if peer.version != PROTOCOL_VERSION {
            return Err(SessionError::Protocol(ProtocolError::VersionMismatch {
                peer: peer.version,
                local: PROTOCOL_VERSION,
            }));
        }
        tracing::debug!(peer = %peer.device_name, session = %peer.session_id, "active session ok");
        let stream = framed.into_inner();
        self.inner
            .call((stream, cx))
            .await
            .map_err(SessionError::Inner)
    }
}

impl<F> ActiveSessionService<F> {
    pub fn layer<C>() -> impl FactoryLayer<C, F, Factory = Self>
    where
        C: Param<LocalDevice>,
    {
        layer_fn(|c: &C, inner| {
            let LocalDevice { name } = c.param();
            ActiveSessionService {
                device_name: name,
                inner,
            }
        })
    }
}

impl<F: MakeService> MakeService for ActiveSessionService<F> {
    type Service = ActiveSessionService<F::Service>;
    type Error = F::Error;

    fn make_via_ref(&self, old: Option<&Self::Service>) -> Result<Self::Service, Self::Error> {
        Ok(ActiveSessionService {
            device_name: self.device_name.clone(),
            inner: self.inner.make_via_ref(old.map(|o| &o.inner))?,
        })
    }
}

impl<F: AsyncMakeService> AsyncMakeService for ActiveSessionService<F> {
    type Service = ActiveSessionService<F::Service>;
    type Error = F::Error;

    async fn make_via_ref(
        &self,
        old: Option<&Self::Service>,
    ) -> Result<Self::Service, Self::Error> {
        Ok(ActiveSessionService {
            device_name: self.device_name.clone(),
            inner: self.inner.make_via_ref(old.map(|o| &o.inner)).await?,
        })
    }
}

/// Passive (listener) side: wait Hello, reply HelloAck once, then keep connection open.
#[derive(Clone)]
pub struct PassiveSessionService<T> {
    pub device_name: String,
    pub inner: T,
}

impl<S, CX, T> Service<(S, CX)> for PassiveSessionService<T>
where
    S: AsyncRead + AsyncWrite + Unpin,
    T: Service<(S, CX)>,
{
    type Response = T::Response;
    type Error = SessionError<T::Error>;

    async fn call(&self, (stream, cx): (S, CX)) -> Result<Self::Response, Self::Error> {
        let mut framed = FramedConn::new(stream);
        let frame = match framed.read_frame_ty(FrameType::Hello).await {
            Ok(f) => f,
            Err(ProtocolError::Io(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                // Probe / half-open scan closed without Hello.
                return self
                    .inner
                    .call((framed.into_inner(), cx))
                    .await
                    .map_err(SessionError::Inner);
            }
            Err(e) => return Err(SessionError::Protocol(e)),
        };
        let peer: Hello = frame.decode_as()?;
        if peer.version != PROTOCOL_VERSION {
            return Err(SessionError::Protocol(ProtocolError::VersionMismatch {
                peer: peer.version,
                local: PROTOCOL_VERSION,
            }));
        }

        let ack = Hello {
            version: PROTOCOL_VERSION,
            device_name: self.device_name.clone(),
            session_id: Uuid::new_v4(),
            features: Hello::FEAT_TEXT | Hello::FEAT_FILE | Hello::FEAT_FOLDER,
        };
        framed
            .write_frame(&Frame::encode_msg(FrameType::HelloAck, &ack)?)
            .await?;

        tracing::debug!(peer = %peer.device_name, "passive session ok");
        let stream = framed.into_inner();
        self.inner
            .call((stream, cx))
            .await
            .map_err(SessionError::Inner)
    }
}

impl<F> PassiveSessionService<F> {
    pub fn layer<C>() -> impl FactoryLayer<C, F, Factory = Self>
    where
        C: Param<LocalDevice>,
    {
        layer_fn(|c: &C, inner| {
            let LocalDevice { name } = c.param();
            PassiveSessionService {
                device_name: name,
                inner,
            }
        })
    }
}

impl<F: MakeService> MakeService for PassiveSessionService<F> {
    type Service = PassiveSessionService<F::Service>;
    type Error = F::Error;

    fn make_via_ref(&self, old: Option<&Self::Service>) -> Result<Self::Service, Self::Error> {
        Ok(PassiveSessionService {
            device_name: self.device_name.clone(),
            inner: self.inner.make_via_ref(old.map(|o| &o.inner))?,
        })
    }
}

impl<F: AsyncMakeService> AsyncMakeService for PassiveSessionService<F> {
    type Service = PassiveSessionService<F::Service>;
    type Error = F::Error;

    async fn make_via_ref(
        &self,
        old: Option<&Self::Service>,
    ) -> Result<Self::Service, Self::Error> {
        Ok(PassiveSessionService {
            device_name: self.device_name.clone(),
            inner: self.inner.make_via_ref(old.map(|o| &o.inner)).await?,
        })
    }
}
