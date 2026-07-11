//! Stream payloads through a [`ChunkStore`] so receiver can start before seal.

use std::path::Path;

use bytes::Bytes;
use rsend_core::{
    relay::{ChunkStore, RelayError, RoomId, RoomManifest},
    types::{
        Progress, RateMeter, TransferDirection, TransferId, TransferItemKind, TransferPhase,
    },
};
use tokio::{
    fs::File,
    io::{AsyncReadExt, AsyncWriteExt},
    sync::broadcast,
};
use tracing::info;

#[derive(Debug, Clone)]
pub struct RelayTransferOpts {
    pub chunk_size: usize,
    pub auth_token: Option<String>,
}

impl Default for RelayTransferOpts {
    fn default() -> Self {
        Self {
            chunk_size: 256 * 1024,
            auth_token: None,
        }
    }
}

pub struct RelaySender<'a, S: ChunkStore> {
    pub store: &'a S,
    pub opts: RelayTransferOpts,
    pub progress: Option<broadcast::Sender<Progress>>,
}

impl<'a, S: ChunkStore> RelaySender<'a, S> {
    pub async fn send_bytes(
        &self,
        room: RoomId,
        name: impl Into<String>,
        kind: TransferItemKind,
        mut data: &[u8],
    ) -> Result<TransferId, RelayError> {
        let transfer_id = TransferId::new();
        let name = name.into();
        let total = data.len() as u64;
        let manifest = RoomManifest {
            room: room.clone(),
            transfer_id,
            kind,
            name,
            total_bytes: Some(total),
            chunk_size: self.opts.chunk_size as u32,
            total_chunks: None,
            sealed: false,
            auth_token: self.opts.auth_token.clone(),
        };
        let transfer_name = manifest.name.clone();
        self.store.put_manifest(&manifest).await?;

        let mut seq = 0u64;
        let mut sent = 0u64;
        let mut rate = RateMeter::new();
        while !data.is_empty() {
            let n = data.len().min(self.opts.chunk_size);
            let chunk = Bytes::copy_from_slice(&data[..n]);
            data = &data[n..];
            self.store.put_chunk(&room, seq, chunk).await?;
            seq += 1;
            sent += n as u64;
            self.emit(
                transfer_id,
                sent,
                Some(total),
                None,
                Some(transfer_name.clone()),
                TransferDirection::Send,
                &mut rate,
                TransferPhase::Transferring,
            );
        }
        self.store.seal(&room, seq).await?;
        info!(%room, chunks = seq, bytes = sent, "relay send sealed");
        Ok(transfer_id)
    }

    pub async fn send_file(
        &self,
        room: RoomId,
        path: impl AsRef<Path>,
    ) -> Result<TransferId, RelayError> {
        let path = path.as_ref();
        let meta = tokio::fs::metadata(path).await?;
        let name = path
            .file_name()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_else(|| "file.bin".into());
        let transfer_id = TransferId::new();
        let total = meta.len();
        let manifest = RoomManifest {
            room: room.clone(),
            transfer_id,
            kind: TransferItemKind::File,
            name,
            total_bytes: Some(total),
            chunk_size: self.opts.chunk_size as u32,
            total_chunks: None,
            sealed: false,
            auth_token: self.opts.auth_token.clone(),
        };
        let transfer_name = manifest.name.clone();
        self.store.put_manifest(&manifest).await?;

        let mut file = File::open(path).await?;
        let mut buf = vec![0u8; self.opts.chunk_size];
        let mut seq = 0u64;
        let mut sent = 0u64;
        let mut rate = RateMeter::new();
        loop {
            let n = file.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            self.store
                .put_chunk(&room, seq, Bytes::copy_from_slice(&buf[..n]))
                .await?;
            seq += 1;
            sent += n as u64;
            self.emit(
                transfer_id,
                sent,
                Some(total),
                None,
                Some(transfer_name.clone()),
                TransferDirection::Send,
                &mut rate,
                TransferPhase::Transferring,
            );
        }
        self.store.seal(&room, seq).await?;
        info!(%room, chunks = seq, bytes = sent, "relay file sealed");
        Ok(transfer_id)
    }

    fn emit(
        &self,
        id: TransferId,
        done: u64,
        total: Option<u64>,
        path: Option<String>,
        name: Option<String>,
        direction: TransferDirection,
        rate: &mut RateMeter,
        phase: TransferPhase,
    ) {
        if let Some(tx) = &self.progress {
            let (bps, eta, frac) = rate.sample(done, total);
            let _ = tx.send(Progress {
                transfer_id: id,
                direction,
                phase,
                name,
                bytes_done: done,
                bytes_total: total,
                bytes_per_sec: bps,
                eta_secs: eta,
                fraction: frac,
                path,
            });
        }
    }
}

pub struct RelayReceiver<'a, S: ChunkStore> {
    pub store: &'a S,
    pub progress: Option<broadcast::Sender<Progress>>,
}

impl<'a, S: ChunkStore> RelayReceiver<'a, S> {
    async fn wait_manifest(&self, room: &RoomId) -> Result<RoomManifest, RelayError> {
        loop {
            if let Some(m) = self.store.get_manifest(room).await? {
                return Ok(m);
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// Pull chunks into memory (small/text). Overlaps with sender.
    pub async fn recv_all(&self, room: &RoomId) -> Result<(RoomManifest, Vec<u8>), RelayError> {
        let manifest = self.wait_manifest(room).await?;
        let mut out = Vec::new();
        let mut seq = 0u64;
        let mut rate = RateMeter::new();
        loop {
            match self.store.get_chunk(room, seq).await? {
                Some(chunk) => {
                    out.extend_from_slice(&chunk);
                    self.emit(
                        manifest.transfer_id,
                        out.len() as u64,
                        manifest.total_bytes,
                        Some(manifest.name.clone()),
                        Some(manifest.name.clone()),
                        &mut rate,
                        TransferPhase::Transferring,
                    );
                    seq += 1;
                }
                None => break,
            }
        }
        Ok((manifest, out))
    }

    /// Stream chunks to disk as they arrive (true pipeline; no full buffer).
    pub async fn recv_to_file(
        &self,
        room: &RoomId,
        dest: impl AsRef<Path>,
    ) -> Result<RoomManifest, RelayError> {
        let manifest = self.wait_manifest(room).await?;
        if let Some(parent) = dest.as_ref().parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let mut f = File::create(dest.as_ref()).await?;
        let mut seq = 0u64;
        let mut written = 0u64;
        let mut rate = RateMeter::new();
        loop {
            match self.store.get_chunk(room, seq).await? {
                Some(chunk) => {
                    f.write_all(&chunk).await?;
                    written += chunk.len() as u64;
                    self.emit(
                        manifest.transfer_id,
                        written,
                        manifest.total_bytes,
                        Some(dest.as_ref().display().to_string()),
                        Some(manifest.name.clone()),
                        &mut rate,
                        TransferPhase::Transferring,
                    );
                    seq += 1;
                }
                None => break,
            }
        }
        f.flush().await?;
        Ok(manifest)
    }

    fn emit(
        &self,
        id: TransferId,
        done: u64,
        total: Option<u64>,
        path: Option<String>,
        name: Option<String>,
        rate: &mut RateMeter,
        phase: TransferPhase,
    ) {
        if let Some(tx) = &self.progress {
            let (bps, eta, frac) = rate.sample(done, total);
            let _ = tx.send(Progress {
                transfer_id: id,
                direction: TransferDirection::Receive,
                phase,
                name,
                bytes_done: done,
                bytes_total: total,
                bytes_per_sec: bps,
                eta_secs: eta,
                fraction: frac,
                path,
            });
        }
    }
}
