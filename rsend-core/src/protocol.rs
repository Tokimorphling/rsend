//! Wire protocol: framed messages for control and bulk transfer.
//!
//! ## Frame layout
//!
//! ```text
//! [u32 BE length][u8 type][payload...]
//! ```
//!
//! Control payloads use postcard. Chunk payloads are raw bytes.
//!
//! ## Key Components
//!
//! - [`FrameType`]: discriminant
//! - [`Frame`]: decoded frame
//! - [`Hello`] / [`Offer`] / [`ItemMeta`]: control messages

use bytes::{Buf, BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{
    error::ProtocolError,
    types::{TransferId, TransferItemKind},
};

/// Current protocol version advertised in Hello.
pub const PROTOCOL_VERSION: u16 = 1;

/// Maximum control payload size (chunks may be larger and use streaming writes).
pub const MAX_CONTROL_PAYLOAD: usize = 4 * 1024 * 1024;

/// Frame discriminant on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameType {
    Hello = 1,
    HelloAck = 2,
    Offer = 3,
    Accept = 4,
    Reject = 5,
    Meta = 6,
    Chunk = 7,
    Progress = 8,
    Done = 9,
    Abort = 10,
    Text = 11,
}

impl FrameType {
    pub fn from_u8(v: u8) -> Result<Self, ProtocolError> {
        Ok(match v {
            1 => Self::Hello,
            2 => Self::HelloAck,
            3 => Self::Offer,
            4 => Self::Accept,
            5 => Self::Reject,
            6 => Self::Meta,
            7 => Self::Chunk,
            8 => Self::Progress,
            9 => Self::Done,
            10 => Self::Abort,
            11 => Self::Text,
            other => return Err(ProtocolError::UnknownFrameType(other)),
        })
    }
}

/// Decoded frame with optional typed payload bytes.
#[derive(Debug, Clone)]
pub struct Frame {
    pub ty: FrameType,
    pub payload: Bytes,
}

impl Frame {
    pub fn new(ty: FrameType, payload: impl Into<Bytes>) -> Self {
        Self {
            ty,
            payload: payload.into(),
        }
    }

    pub fn empty(ty: FrameType) -> Self {
        Self {
            ty,
            payload: Bytes::new(),
        }
    }

    /// Encode into length-prefixed buffer.
    pub fn encode(&self, dst: &mut BytesMut) {
        let len = 1u32
            .checked_add(self.payload.len() as u32)
            .expect("frame length overflow");
        dst.reserve(4 + len as usize);
        dst.put_u32(len);
        dst.put_u8(self.ty as u8);
        dst.extend_from_slice(&self.payload);
    }

    /// Try decode one full frame from buffer; returns `None` if incomplete.
    pub fn try_decode(src: &mut BytesMut) -> Result<Option<Self>, ProtocolError> {
        if src.len() < 5 {
            return Ok(None);
        }
        let mut peek = &src[..];
        let len = peek.get_u32() as usize;
        if len == 0 {
            return Err(ProtocolError::InvalidHeader);
        }
        if src.len() < 4 + len {
            return Ok(None);
        }
        src.advance(4);
        let ty = FrameType::from_u8(src.get_u8())?;
        let payload_len = len - 1;
        if payload_len > MAX_CONTROL_PAYLOAD && ty != FrameType::Chunk {
            return Err(ProtocolError::PayloadTooLarge(payload_len));
        }
        let payload = src.split_to(payload_len).freeze();
        Ok(Some(Self { ty, payload }))
    }

    pub fn decode_as<T: for<'de> Deserialize<'de>>(&self) -> Result<T, ProtocolError> {
        postcard::from_bytes(&self.payload).map_err(|e| ProtocolError::Decode(e.to_string()))
    }

    pub fn encode_msg<T: Serialize>(ty: FrameType, msg: &T) -> Result<Self, ProtocolError> {
        let payload =
            postcard::to_allocvec(msg).map_err(|e| ProtocolError::Encode(e.to_string()))?;
        Ok(Self::new(ty, payload))
    }
}

/// Capability / identity handshake.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Hello {
    pub version: u16,
    pub device_name: String,
    pub session_id: Uuid,
    pub features: u32,
}

impl Hello {
    pub const FEAT_TEXT: u32 = 1 << 0;
    pub const FEAT_FILE: u32 = 1 << 1;
    pub const FEAT_FOLDER: u32 = 1 << 2;

    pub fn local(device_name: impl Into<String>) -> Self {
        Self {
            version: PROTOCOL_VERSION,
            device_name: device_name.into(),
            session_id: Uuid::new_v4(),
            features: Self::FEAT_TEXT | Self::FEAT_FILE | Self::FEAT_FOLDER,
        }
    }
}

/// Intent to send one logical item (file / text / folder).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Offer {
    pub transfer_id: TransferId,
    pub kind: TransferItemKind,
    pub name: String,
    pub total_bytes: Option<u64>,
    /// Optional PIN / token for auth middleware.
    pub auth_token: Option<String>,
}

/// Per-entry metadata before chunk stream (files / folder members).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ItemMeta {
    pub transfer_id: TransferId,
    pub relative_path: String,
    pub size: u64,
    pub is_dir: bool,
    pub mtime_secs: Option<i64>,
}

/// Text payload (clipboard / quick text).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TextPayload {
    pub transfer_id: TransferId,
    pub text: String,
}

/// Abort reason.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Abort {
    pub transfer_id: Option<TransferId>,
    pub reason: String,
}

/// Accept response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Accept {
    pub transfer_id: TransferId,
}

/// Reject response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Reject {
    pub transfer_id: TransferId,
    pub reason: String,
}

/// Done marker.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Done {
    pub transfer_id: TransferId,
    pub bytes_written: u64,
}
