//! Cloud / multi-hop relay API (chunk pipeline).
//!
//! Overlaps sender and receiver: B starts pulling as soon as chunk 0 lands.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use rsend_core::relay::RoomId;
use rsend_core::types::{Progress, TransferId, TransferItemKind};
use rsend_services::relay::{
    FileChunkStore, MemoryChunkStore, RelayReceiver, RelaySender, RelayTransferOpts,
};
use tokio::sync::broadcast;

/// Where chunks live.
#[derive(Clone)]
pub enum RelayBackend {
    /// In-process (tests / same binary).
    Memory(MemoryChunkStore),
    /// Directory with S3-like keys (multi-process / NFS / later rsync to S3).
    File(FileChunkStore),
}

impl RelayBackend {
    pub fn memory() -> Self {
        Self::Memory(MemoryChunkStore::new())
    }

    pub fn file(root: impl Into<PathBuf>) -> Self {
        Self::File(FileChunkStore::new(root))
    }
}

#[derive(Clone)]
pub struct RelayClient {
    backend: RelayBackend,
    opts: RelayTransferOpts,
    progress: broadcast::Sender<Progress>,
}

impl RelayClient {
    pub fn new(backend: RelayBackend, opts: RelayTransferOpts) -> Self {
        let (progress, _) = broadcast::channel(64);
        Self {
            backend,
            opts,
            progress,
        }
    }

    pub fn subscribe_progress(&self) -> broadcast::Receiver<Progress> {
        self.progress.subscribe()
    }

    pub async fn send_text(&self, room: RoomId, text: impl AsRef<[u8]>) -> anyhow::Result<TransferId> {
        match &self.backend {
            RelayBackend::Memory(s) => {
                let sender = RelaySender {
                    store: s,
                    opts: self.opts.clone(),
                    progress: Some(self.progress.clone()),
                };
                Ok(sender
                    .send_bytes(room, "clipboard.txt", TransferItemKind::Text, text.as_ref())
                    .await?)
            }
            RelayBackend::File(s) => {
                let sender = RelaySender {
                    store: s,
                    opts: self.opts.clone(),
                    progress: Some(self.progress.clone()),
                };
                Ok(sender
                    .send_bytes(room, "clipboard.txt", TransferItemKind::Text, text.as_ref())
                    .await?)
            }
        }
    }

    pub async fn send_file(&self, room: RoomId, path: impl AsRef<Path>) -> anyhow::Result<TransferId> {
        match &self.backend {
            RelayBackend::Memory(s) => {
                let sender = RelaySender {
                    store: s,
                    opts: self.opts.clone(),
                    progress: Some(self.progress.clone()),
                };
                Ok(sender.send_file(room, path).await?)
            }
            RelayBackend::File(s) => {
                let sender = RelaySender {
                    store: s,
                    opts: self.opts.clone(),
                    progress: Some(self.progress.clone()),
                };
                Ok(sender.send_file(room, path).await?)
            }
        }
    }

    pub async fn recv_to_file(
        &self,
        room: &RoomId,
        dest: impl AsRef<Path>,
    ) -> anyhow::Result<String> {
        match &self.backend {
            RelayBackend::Memory(s) => {
                let rx = RelayReceiver {
                    store: s,
                    progress: Some(self.progress.clone()),
                };
                let m = rx.recv_to_file(room, dest).await?;
                Ok(m.name)
            }
            RelayBackend::File(s) => {
                let rx = RelayReceiver {
                    store: s,
                    progress: Some(self.progress.clone()),
                };
                let m = rx.recv_to_file(room, dest).await?;
                Ok(m.name)
            }
        }
    }

    pub async fn recv_text(&self, room: &RoomId) -> anyhow::Result<String> {
        match &self.backend {
            RelayBackend::Memory(s) => {
                let rx = RelayReceiver {
                    store: s,
                    progress: Some(self.progress.clone()),
                };
                let (_m, data) = rx.recv_all(room).await?;
                Ok(String::from_utf8_lossy(&data).into_owned())
            }
            RelayBackend::File(s) => {
                let rx = RelayReceiver {
                    store: s,
                    progress: Some(self.progress.clone()),
                };
                let (_m, data) = rx.recv_all(room).await?;
                Ok(String::from_utf8_lossy(&data).into_owned())
            }
        }
    }
}

/// Shared memory backend handle for same-process A/B demos.
pub fn shared_memory() -> Arc<MemoryChunkStore> {
    Arc::new(MemoryChunkStore::new())
}
