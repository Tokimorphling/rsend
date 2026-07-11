//! Chunk-store backends and A→B pipeline helpers.
//!
//! - [`memory`]: in-process store (tests + same-host relay)
//! - [`file`]: directory layout mirroring S3 keys (cheap multi-process)
//! - [`pipeline`]: stream file/text through any [`ChunkStore`] with overlap

pub mod file;
pub mod memory;
pub mod pipeline;

pub use file::FileChunkStore;
pub use memory::MemoryChunkStore;
pub use pipeline::{RelayReceiver, RelaySender, RelayTransferOpts};
