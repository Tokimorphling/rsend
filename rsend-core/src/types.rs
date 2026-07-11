//! Transfer domain types shared by API and services.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Stable id for one send/receive job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TransferId(pub Uuid);

impl TransferId {
    pub fn new() -> Self {
        Self(Uuid::new_v4())
    }
}

impl Default for TransferId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for TransferId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// What is being transferred.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum TransferItemKind {
    File = 1,
    Text = 2,
    Folder = 3,
}

/// Progress snapshot for UI / CLI.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Progress {
    pub transfer_id: TransferId,
    pub bytes_done: u64,
    pub bytes_total: Option<u64>,
    pub path: Option<String>,
}
