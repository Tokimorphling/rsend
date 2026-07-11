//! Directory-backed store (S3 key layout on disk). Good for multi-process tests.

use std::path::{Path, PathBuf};

use bytes::Bytes;
use rsend_core::relay::{s3_layout, ChunkStore, RelayError, RoomId, RoomManifest};
use tokio::fs;

#[derive(Clone, Debug)]
pub struct FileChunkStore {
    root: PathBuf,
}

impl FileChunkStore {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    fn path(&self, key: &str) -> PathBuf {
        self.root.join(key)
    }

    async fn write_atomic(path: &Path, data: &[u8]) -> Result<(), RelayError> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).await?;
        }
        let tmp = path.with_extension("tmp");
        fs::write(&tmp, data).await?;
        fs::rename(&tmp, path).await?;
        Ok(())
    }
}

impl ChunkStore for FileChunkStore {
    async fn put_manifest(&self, manifest: &RoomManifest) -> Result<(), RelayError> {
        let key = s3_layout::manifest_key(&manifest.room);
        let body = serde_json::to_vec(manifest)
            .map_err(|e| RelayError::Backend(e.to_string()))?;
        Self::write_atomic(&self.path(&key), &body).await
    }

    async fn get_manifest(&self, room: &RoomId) -> Result<Option<RoomManifest>, RelayError> {
        let path = self.path(&s3_layout::manifest_key(room));
        match fs::read(&path).await {
            Ok(b) => {
                let m = serde_json::from_slice(&b)
                    .map_err(|e| RelayError::Backend(e.to_string()))?;
                Ok(Some(m))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    async fn put_chunk(&self, room: &RoomId, seq: u64, data: Bytes) -> Result<(), RelayError> {
        let key = s3_layout::chunk_key(room, seq);
        Self::write_atomic(&self.path(&key), &data).await
    }

    async fn get_chunk(&self, room: &RoomId, seq: u64) -> Result<Option<Bytes>, RelayError> {
        // poll filesystem (S3 clients would List/Head with backoff)
        let path = self.path(&s3_layout::chunk_key(room, seq));
        let sealed = self.path(&s3_layout::sealed_key(room));
        for _ in 0..10_000 {
            match fs::read(&path).await {
                Ok(b) => return Ok(Some(Bytes::from(b))),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    if fs::try_exists(&sealed).await.unwrap_or(false) {
                        return Ok(None);
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
                Err(e) => return Err(e.into()),
            }
        }
        Err(RelayError::Backend("get_chunk timeout".into()))
    }

    async fn seal(&self, room: &RoomId, total_chunks: u64) -> Result<(), RelayError> {
        if let Some(mut m) = self.get_manifest(room).await? {
            m.sealed = true;
            m.total_chunks = Some(total_chunks);
            self.put_manifest(&m).await?;
        }
        let key = s3_layout::sealed_key(room);
        Self::write_atomic(&self.path(&key), total_chunks.to_string().as_bytes())
            .await
    }
}
