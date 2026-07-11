//! Cloud / multi-hop relay model: **chunked pipeline**, not whole-object storage.
//!
//! # Can AWS S3 stream A→B concurrently?
//!
//! **Not on a single object.** While multipart upload is incomplete, other clients
//! generally cannot read the object. `GetObject` on an uncommitted key fails or
//! returns the previous version — there is no “read partial multipart upload”.
//!
//! ## Patterns that *do* allow A-upload-while-B-download
//!
//! 1. **Chunked multi-key (S3-friendly)** — recommended for pure object storage:
//!    - A uploads `rooms/{room}/c/{seq:08}` as each chunk completes
//!    - B lists / polls / is notified and downloads `seq` as soon as it appears
//!    - Manifest `rooms/{room}/manifest.json` holds total, sealed flag, meta
//!    - Latency ≈ one chunk; throughput ≈ min(up, down); storage = full copy
//!
//! 2. **True byte pipe (WebSocket / QUIC / TCP relay server)** — no S3:
//!    - Server `tee`s A’s stream to B; zero full-object buffering when both online
//!    - Best for “live” transfer; needs always-on relay process
//!
//! 3. **S3 Transfer Acceleration / multipart** — faster *upload only*; does not
//!    enable concurrent download of the same incomplete object.
//!
//! [`ChunkStore`] abstracts (1). LAN TCP remains the zero-copy path when peers
//! share a network.

use std::future::Future;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::error::TransportError;
use crate::types::{TransferId, TransferItemKind};

/// Logical rendezvous room (share code / link).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RoomId(pub String);

impl RoomId {
    pub fn new() -> Self {
        Self(Uuid::new_v4().to_string())
    }

    pub fn from_code(code: impl Into<String>) -> Self {
        Self(code.into())
    }
}

impl Default for RoomId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for RoomId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Room-level transfer intent (control plane).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RoomManifest {
    pub room: RoomId,
    pub transfer_id: TransferId,
    pub kind: TransferItemKind,
    pub name: String,
    pub total_bytes: Option<u64>,
    pub chunk_size: u32,
    /// None until sender seals.
    pub total_chunks: Option<u64>,
    pub sealed: bool,
    pub auth_token: Option<String>,
}

/// One pipeline chunk.
#[derive(Debug, Clone)]
pub struct Chunk {
    pub seq: u64,
    pub data: Bytes,
}

/// Pluggable object/chunk backend (memory, disk, S3, R2, …).
///
/// RPITIT — no `async_trait`.
pub trait ChunkStore: Send + Sync {
    /// Create or replace manifest (sender).
    fn put_manifest(
        &self,
        manifest: &RoomManifest,
    ) -> impl Future<Output = Result<(), RelayError>> + Send;

    fn get_manifest(
        &self,
        room: &RoomId,
    ) -> impl Future<Output = Result<Option<RoomManifest>, RelayError>> + Send;

    /// Publish chunk `seq` (sender). Must become visible to getters promptly.
    fn put_chunk(
        &self,
        room: &RoomId,
        seq: u64,
        data: Bytes,
    ) -> impl Future<Output = Result<(), RelayError>> + Send;

    /// Wait until chunk `seq` exists or room is sealed without it.
    fn get_chunk(
        &self,
        room: &RoomId,
        seq: u64,
    ) -> impl Future<Output = Result<Option<Bytes>, RelayError>> + Send;

    /// Mark complete; `total_chunks` is exclusive upper bound (0..total).
    fn seal(
        &self,
        room: &RoomId,
        total_chunks: u64,
    ) -> impl Future<Output = Result<(), RelayError>> + Send;
}

#[derive(Debug, thiserror::Error)]
pub enum RelayError {
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("room not found: {0}")]
    NotFound(String),
    #[error("auth failed")]
    Auth,
    #[error("backend: {0}")]
    Backend(String),
    #[error("transport: {0}")]
    Transport(#[from] TransportError),
}

/// Suggested S3 key layout for a room (document + helpers).
pub mod s3_layout {
    use super::RoomId;

    pub fn manifest_key(room: &RoomId) -> String {
        format!("rooms/{}/manifest.json", room.0)
    }

    pub fn chunk_key(room: &RoomId, seq: u64) -> String {
        format!("rooms/{}/c/{seq:08}", room.0)
    }

    pub fn sealed_key(room: &RoomId) -> String {
        format!("rooms/{}/sealed", room.0)
    }
}
