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

/// Upload vs download from this device's perspective.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferDirection {
    Send,
    Receive,
}

/// Lifecycle phase for progress UI.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TransferPhase {
    Connecting,
    Negotiating,
    Transferring,
    Done,
    Failed,
}

/// Progress snapshot for UI / CLI.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Progress {
    pub transfer_id: TransferId,
    pub direction: TransferDirection,
    pub phase: TransferPhase,
    pub name: Option<String>,
    pub bytes_done: u64,
    pub bytes_total: Option<u64>,
    /// Instantaneous-ish rate over the last sample window (bytes/sec).
    pub bytes_per_sec: Option<f64>,
    /// Estimated remaining seconds (None if unknown / stalled).
    pub eta_secs: Option<f64>,
    /// 0.0..=1.0 when total known.
    pub fraction: Option<f64>,
    pub path: Option<String>,
}

impl Progress {
    pub fn fraction_of(done: u64, total: Option<u64>) -> Option<f64> {
        let total = total.filter(|t| *t > 0)?;
        Some((done as f64 / total as f64).clamp(0.0, 1.0))
    }
}

/// Rolling throughput estimator (not thread-safe by itself; use behind lock / local).
#[derive(Debug, Clone)]
pub struct RateMeter {
    started: std::time::Instant,
    last_t: std::time::Instant,
    last_bytes: u64,
    window_bps: Option<f64>,
}

impl Default for RateMeter {
    fn default() -> Self {
        Self::new()
    }
}

impl RateMeter {
    pub fn new() -> Self {
        let now = std::time::Instant::now();
        Self {
            started: now,
            last_t: now,
            last_bytes: 0,
            window_bps: None,
        }
    }

    /// Update with absolute bytes transferred; returns (window_bps, eta_secs, fraction).
    pub fn sample(
        &mut self,
        bytes_done: u64,
        bytes_total: Option<u64>,
    ) -> (Option<f64>, Option<f64>, Option<f64>) {
        let now = std::time::Instant::now();
        let dt = now.duration_since(self.last_t).as_secs_f64();
        if dt >= 0.15 {
            let db = bytes_done.saturating_sub(self.last_bytes) as f64;
            let inst = db / dt;
            self.window_bps = Some(match self.window_bps {
                Some(prev) => prev * 0.65 + inst * 0.35,
                None => inst,
            });
            self.last_t = now;
            self.last_bytes = bytes_done;
        } else if self.window_bps.is_none() {
            let elapsed = now.duration_since(self.started).as_secs_f64().max(1e-3);
            self.window_bps = Some(bytes_done as f64 / elapsed);
        }

        let eta = match (bytes_total, self.window_bps) {
            (Some(total), Some(bps)) if bps > 1.0 && bytes_done < total => {
                Some((total - bytes_done) as f64 / bps)
            }
            _ => None,
        };
        let frac = Progress::fraction_of(bytes_done, bytes_total);
        (self.window_bps, eta, frac)
    }

    pub fn average_bps(&self, bytes_done: u64) -> f64 {
        let elapsed = self.started_elapsed_secs();
        bytes_done as f64 / elapsed
    }

    pub fn started_elapsed_secs(&self) -> f64 {
        self.started.elapsed().as_secs_f64().max(1e-3)
    }
}
