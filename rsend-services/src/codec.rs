//! Framed connection helpers over any `AsyncRead + AsyncWrite`.

use bytes::BytesMut;
use rsend_core::{
    error::ProtocolError,
    protocol::{Frame, FrameType},
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Read/write [`Frame`] values on a stream.
pub struct FramedConn<S> {
    pub stream: S,
    read_buf: BytesMut,
}

impl<S> FramedConn<S> {
    pub fn new(stream: S) -> Self {
        Self {
            stream,
            read_buf: BytesMut::with_capacity(8 * 1024),
        }
    }

    pub fn into_inner(self) -> S {
        self.stream
    }
}

impl<S: AsyncRead + Unpin> FramedConn<S> {
    pub async fn read_frame(&mut self) -> Result<Frame, ProtocolError> {
        loop {
            if let Some(frame) = Frame::try_decode(&mut self.read_buf)? {
                return Ok(frame);
            }
            let n = self.stream.read_buf(&mut self.read_buf).await?;
            if n == 0 {
                return Err(ProtocolError::Io(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "connection closed while reading frame",
                )));
            }
        }
    }

    pub async fn read_frame_ty(&mut self, expected: FrameType) -> Result<Frame, ProtocolError> {
        let frame = self.read_frame().await?;
        if frame.ty != expected {
            return Err(ProtocolError::UnexpectedFrame {
                expected,
                got: frame.ty,
            });
        }
        Ok(frame)
    }
}

impl<S: AsyncWrite + Unpin> FramedConn<S> {
    pub async fn write_frame(&mut self, frame: &Frame) -> Result<(), ProtocolError> {
        let mut buf = BytesMut::new();
        frame.encode(&mut buf);
        self.stream.write_all(&buf).await?;
        self.stream.flush().await?;
        Ok(())
    }
}
