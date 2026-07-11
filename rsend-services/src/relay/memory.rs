//! In-memory [`ChunkStore`] with wait/notify (true pipelining).

use std::{collections::HashMap, sync::Arc};

use bytes::Bytes;
use rsend_core::relay::{ChunkStore, RelayError, RoomId, RoomManifest};
use tokio::sync::{Notify, RwLock};

#[derive(Default)]
struct RoomData {
    manifest: Option<RoomManifest>,
    chunks: HashMap<u64, Bytes>,
    sealed: bool,
    total_chunks: Option<u64>,
}

struct RoomState {
    data: RwLock<RoomData>,
    /// Signaled on any manifest/chunk/seal update.
    notify: Notify,
}

impl Default for RoomState {
    fn default() -> Self {
        Self {
            data: RwLock::new(RoomData::default()),
            notify: Notify::new(),
        }
    }
}

/// Shared in-process store — A `put_chunk` unblocks B `get_chunk` immediately.
#[derive(Clone, Default)]
pub struct MemoryChunkStore {
    rooms: Arc<RwLock<HashMap<String, Arc<RoomState>>>>,
}

impl MemoryChunkStore {
    pub fn new() -> Self {
        Self::default()
    }

    async fn room(&self, id: &RoomId) -> Arc<RoomState> {
        let mut map = self.rooms.write().await;
        map.entry(id.0.clone())
            .or_insert_with(|| Arc::new(RoomState::default()))
            .clone()
    }

    async fn try_room(&self, id: &RoomId) -> Option<Arc<RoomState>> {
        self.rooms.read().await.get(&id.0).cloned()
    }
}

impl ChunkStore for MemoryChunkStore {
    async fn put_manifest(&self, manifest: &RoomManifest) -> Result<(), RelayError> {
        let room = self.room(&manifest.room).await;
        {
            let mut st = room.data.write().await;
            st.manifest = Some(manifest.clone());
        }
        room.notify.notify_waiters();
        Ok(())
    }

    async fn get_manifest(&self, room: &RoomId) -> Result<Option<RoomManifest>, RelayError> {
        let Some(inner) = self.try_room(room).await else {
            return Ok(None);
        };
        Ok(inner.data.read().await.manifest.clone())
    }

    async fn put_chunk(&self, room: &RoomId, seq: u64, data: Bytes) -> Result<(), RelayError> {
        let room = self.room(room).await;
        {
            let mut st = room.data.write().await;
            st.chunks.insert(seq, data);
        }
        room.notify.notify_waiters();
        Ok(())
    }

    async fn get_chunk(&self, room: &RoomId, seq: u64) -> Result<Option<Bytes>, RelayError> {
        loop {
            let inner = match self.try_room(room).await {
                Some(r) => r,
                None => {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    continue;
                }
            };

            // Register waiter before re-check to avoid lost wakeups.
            let notified = inner.notify.notified();
            {
                let st = inner.data.read().await;
                if let Some(b) = st.chunks.get(&seq) {
                    return Ok(Some(b.clone()));
                }
                if st.sealed {
                    if let Some(total) = st.total_chunks {
                        if seq >= total {
                            return Ok(None);
                        }
                    }
                    return Err(RelayError::Backend(format!(
                        "sealed room missing chunk {seq}"
                    )));
                }
            }
            notified.await;
        }
    }

    async fn seal(&self, room: &RoomId, total_chunks: u64) -> Result<(), RelayError> {
        let room = self.room(room).await;
        {
            let mut st = room.data.write().await;
            st.sealed = true;
            st.total_chunks = Some(total_chunks);
            if let Some(m) = &mut st.manifest {
                m.sealed = true;
                m.total_chunks = Some(total_chunks);
            }
        }
        room.notify.notify_waiters();
        Ok(())
    }
}
