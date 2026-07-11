//! Leaf transfer handler (receive path).
//!
//! After session is established, loops on Offer → Accept → payload → Done so one
//! TCP connection can carry many transfers (long-lived peer link).

use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use rsend_core::{
    error::ProtocolError,
    protocol::{Accept, Done, Frame, FrameType, ItemMeta, Offer, Reject, TextPayload},
    types::{
        Progress, RateMeter, TransferDirection, TransferId, TransferItemKind, TransferPhase,
    },
};
use service_async::{AsyncMakeService, MakeService, Service};
use tokio::{
    fs::{self, File},
    io::{AsyncRead, AsyncWrite, AsyncWriteExt},
    sync::{broadcast, mpsc, oneshot},
};

use crate::codec::FramedConn;

/// Save directory and auto-accept policy.
#[derive(Debug, Clone)]
pub struct TransferHandlerConfig {
    pub save_dir: PathBuf,
    pub auto_accept: bool,
    pub auth_token: Option<String>,
    /// When `auto_accept` is false, ask this gate (CLI/UI).
    pub accept_gate: Option<AcceptGate>,
}

impl Default for TransferHandlerConfig {
    fn default() -> Self {
        Self {
            save_dir: PathBuf::from("."),
            auto_accept: true,
            auth_token: None,
            accept_gate: None,
        }
    }
}

/// Pending inbound offer awaiting human/API decision.
#[derive(Debug, Clone)]
pub struct IncomingOffer {
    pub transfer_id: TransferId,
    pub kind: TransferItemKind,
    pub name: String,
    pub total_bytes: Option<u64>,
    pub peer_hint: Option<String>,
}

/// Bidirectional accept channel: handler asks, UI answers.
#[derive(Clone, Debug)]
pub struct AcceptGate {
    tx: mpsc::Sender<AcceptRequest>,
}

#[derive(Debug)]
pub struct AcceptRequest {
    pub offer: IncomingOffer,
    pub respond: oneshot::Sender<bool>,
}

impl AcceptGate {
    pub fn new(buffer: usize) -> (Self, mpsc::Receiver<AcceptRequest>) {
        let (tx, rx) = mpsc::channel(buffer);
        (Self { tx }, rx)
    }

    pub async fn ask(&self, offer: IncomingOffer) -> Result<bool, TransferError> {
        let (respond, rx) = oneshot::channel();
        self.tx
            .send(AcceptRequest { offer, respond })
            .await
            .map_err(|_| TransferError::Rejected("accept gate closed".into()))?;
        rx.await
            .map_err(|_| TransferError::Rejected("accept cancelled".into()))
    }
}

/// Outcome of one logical transfer on a session.
#[derive(Debug, Clone)]
pub struct ReceiveOutcome {
    pub transfer_id: TransferId,
    pub kind: TransferItemKind,
    pub name: String,
    pub bytes_written: u64,
    pub saved_path: Option<PathBuf>,
    pub text: Option<String>,
    /// Average throughput for the transfer (bytes/sec).
    pub bytes_per_sec: Option<f64>,
    /// Wall time of payload transfer.
    pub elapsed_secs: Option<f64>,
}

/// Event bus for API / CLI progress.
#[derive(Clone)]
pub struct ProgressBus {
    tx: broadcast::Sender<Progress>,
}

impl ProgressBus {
    pub fn new(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(capacity);
        Self { tx }
    }

    pub fn subscribe(&self) -> broadcast::Receiver<Progress> {
        self.tx.subscribe()
    }

    pub fn emit(&self, p: Progress) {
        let _ = self.tx.send(p);
    }
}

/// Receives transfers until the peer closes the connection.
#[derive(Clone)]
pub struct TransferHandler {
    pub config: TransferHandlerConfig,
    pub progress: Arc<ProgressBus>,
    /// Optional sink for each completed transfer (API wires this).
    pub on_receive: Option<broadcast::Sender<ReceiveOutcome>>,
}

impl TransferHandler {
    pub fn factory(
        config: TransferHandlerConfig,
        progress: Arc<ProgressBus>,
        on_receive: Option<broadcast::Sender<ReceiveOutcome>>,
    ) -> Self {
        Self {
            config,
            progress,
            on_receive,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum TransferError {
    #[error("protocol: {0}")]
    Protocol(#[from] ProtocolError),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    #[error("rejected: {0}")]
    Rejected(String),
    #[error("auth failed")]
    AuthFailed,
    #[error("session closed")]
    Closed,
}

/// Summary of a whole connection session.
#[derive(Debug, Default, Clone)]
pub struct SessionSummary {
    pub transfers: usize,
    pub bytes_total: u64,
}

impl<S, CX> Service<(S, CX)> for TransferHandler
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    type Response = SessionSummary;
    type Error = TransferError;

    async fn call(&self, (stream, _cx): (S, CX)) -> Result<Self::Response, Self::Error> {
        let mut framed = FramedConn::new(stream);
        let mut summary = SessionSummary::default();

        loop {
            let frame = match framed.read_frame().await {
                Ok(f) => f,
                Err(ProtocolError::Io(e)) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                    break;
                }
                Err(e) => return Err(e.into()),
            };

            if frame.ty != FrameType::Offer {
                return Err(TransferError::Protocol(ProtocolError::UnexpectedFrame {
                    expected: FrameType::Offer,
                    got: frame.ty,
                }));
            }

            let offer: Offer = frame.decode_as()?;
            let outcome = self.handle_offer(&mut framed, offer).await?;
            summary.transfers += 1;
            summary.bytes_total += outcome.bytes_written;
            if let Some(tx) = &self.on_receive {
                let _ = tx.send(outcome);
            }
        }

        Ok(summary)
    }
}

impl TransferHandler {
    async fn handle_offer<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        framed: &mut FramedConn<S>,
        offer: Offer,
    ) -> Result<ReceiveOutcome, TransferError> {
        if let Some(expected) = &self.config.auth_token {
            match &offer.auth_token {
                Some(got) if got == expected => {}
                _ => {
                    let reject = Reject {
                        transfer_id: offer.transfer_id,
                        reason: "auth failed".into(),
                    };
                    framed
                        .write_frame(&Frame::encode_msg(FrameType::Reject, &reject)?)
                        .await?;
                    return Err(TransferError::AuthFailed);
                }
            }
        }

        if !self.config.auto_accept {
            let allowed = if let Some(gate) = &self.config.accept_gate {
                gate.ask(IncomingOffer {
                    transfer_id: offer.transfer_id,
                    kind: offer.kind,
                    name: offer.name.clone(),
                    total_bytes: offer.total_bytes,
                    peer_hint: None,
                })
                .await?
            } else {
                false
            };
            if !allowed {
                let reject = Reject {
                    transfer_id: offer.transfer_id,
                    reason: "rejected by user".into(),
                };
                framed
                    .write_frame(&Frame::encode_msg(FrameType::Reject, &reject)?)
                    .await?;
                return Err(TransferError::Rejected("rejected by user".into()));
            }
        }

        let accept = Accept {
            transfer_id: offer.transfer_id,
        };
        framed
            .write_frame(&Frame::encode_msg(FrameType::Accept, &accept)?)
            .await?;

        // Announce size to UI before first chunk.
        self.progress.emit(Progress {
            transfer_id: offer.transfer_id,
            direction: TransferDirection::Receive,
            phase: TransferPhase::Negotiating,
            name: Some(offer.name.clone()),
            bytes_done: 0,
            bytes_total: offer.total_bytes,
            bytes_per_sec: None,
            eta_secs: None,
            fraction: Progress::fraction_of(0, offer.total_bytes),
            path: None,
        });

        match offer.kind {
            TransferItemKind::Text => self.recv_text(framed, &offer).await,
            TransferItemKind::File => self.recv_file(framed, &offer).await,
            TransferItemKind::Folder => self.recv_folder(framed, &offer).await,
        }
    }

    async fn recv_text<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        framed: &mut FramedConn<S>,
        offer: &Offer,
    ) -> Result<ReceiveOutcome, TransferError> {
        let frame = framed.read_frame_ty(FrameType::Text).await?;
        let payload: TextPayload = frame.decode_as()?;
        let done = Done {
            transfer_id: offer.transfer_id,
            bytes_written: payload.text.len() as u64,
        };
        framed
            .write_frame(&Frame::encode_msg(FrameType::Done, &done)?)
            .await?;

        let n = payload.text.len() as u64;
        self.progress.emit(Progress {
            transfer_id: offer.transfer_id,
            direction: TransferDirection::Receive,
            phase: TransferPhase::Done,
            name: Some(offer.name.clone()),
            bytes_done: n,
            bytes_total: Some(n),
            bytes_per_sec: None,
            eta_secs: None,
            fraction: Some(1.0),
            path: None,
        });

        Ok(ReceiveOutcome {
            transfer_id: offer.transfer_id,
            kind: TransferItemKind::Text,
            name: offer.name.clone(),
            bytes_written: payload.text.len() as u64,
            saved_path: None,
            text: Some(payload.text),
            bytes_per_sec: None,
            elapsed_secs: None,
        })
    }

    async fn recv_file<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        framed: &mut FramedConn<S>,
        offer: &Offer,
    ) -> Result<ReceiveOutcome, TransferError> {
        let meta_frame = framed.read_frame_ty(FrameType::Meta).await?;
        let meta: ItemMeta = meta_frame.decode_as()?;
        let path = safe_join(&self.config.save_dir, &meta.relative_path)?;
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).await?;
        }
        let mut file = File::create(&path).await?;
        let mut written = 0u64;
        let mut rate = RateMeter::new();
        loop {
            let frame = framed.read_frame().await?;
            match frame.ty {
                FrameType::Chunk => {
                    file.write_all(&frame.payload).await?;
                    written += frame.payload.len() as u64;
                    let (bps, eta, frac) = rate.sample(written, offer.total_bytes);
                    self.progress.emit(Progress {
                        transfer_id: offer.transfer_id,
                        direction: TransferDirection::Receive,
                        phase: TransferPhase::Transferring,
                        name: Some(offer.name.clone()),
                        bytes_done: written,
                        bytes_total: offer.total_bytes,
                        bytes_per_sec: bps,
                        eta_secs: eta,
                        fraction: frac,
                        path: Some(path.display().to_string()),
                    });
                }
                FrameType::Done => break,
                other => {
                    return Err(TransferError::Protocol(ProtocolError::UnexpectedFrame {
                        expected: FrameType::Chunk,
                        got: other,
                    }));
                }
            }
        }
        file.flush().await?;
        let avg = rate.average_bps(written);
        let elapsed = rate.started_elapsed_secs();
        self.progress.emit(Progress {
            transfer_id: offer.transfer_id,
            direction: TransferDirection::Receive,
            phase: TransferPhase::Done,
            name: Some(offer.name.clone()),
            bytes_done: written,
            bytes_total: offer.total_bytes.or(Some(written)),
            bytes_per_sec: Some(avg),
            eta_secs: Some(0.0),
            fraction: Some(1.0),
            path: Some(path.display().to_string()),
        });
        let done = Done {
            transfer_id: offer.transfer_id,
            bytes_written: written,
        };
        framed
            .write_frame(&Frame::encode_msg(FrameType::Done, &done)?)
            .await?;

        Ok(ReceiveOutcome {
            transfer_id: offer.transfer_id,
            kind: TransferItemKind::File,
            name: offer.name.clone(),
            bytes_written: written,
            saved_path: Some(path),
            text: None,
            bytes_per_sec: Some(avg),
            elapsed_secs: Some(elapsed),
        })
    }

    async fn recv_folder<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        framed: &mut FramedConn<S>,
        offer: &Offer,
    ) -> Result<ReceiveOutcome, TransferError> {
        let folder_name = sanitize_name(&offer.name)?;
        let root = safe_join(&self.config.save_dir, &folder_name)?;
        fs::create_dir_all(&root).await?;
        let mut written = 0u64;
        let mut folder_rate = RateMeter::new();
        loop {
            let frame = framed.read_frame().await?;
            match frame.ty {
                FrameType::Meta => {
                    let meta: ItemMeta = frame.decode_as()?;
                    let path = safe_join(&root, &meta.relative_path)?;
                    if meta.is_dir {
                        fs::create_dir_all(&path).await?;
                        continue;
                    }
                    if let Some(parent) = path.parent() {
                        fs::create_dir_all(parent).await?;
                    }
                    let mut file = File::create(&path).await?;
                    let mut file_written = 0u64;
                    while file_written < meta.size {
                        let chunk = framed.read_frame_ty(FrameType::Chunk).await?;
                        file.write_all(&chunk.payload).await?;
                        file_written += chunk.payload.len() as u64;
                        written += chunk.payload.len() as u64;
                        let (bps, eta, frac) = folder_rate.sample(written, offer.total_bytes);
                        self.progress.emit(Progress {
                            transfer_id: offer.transfer_id,
                            direction: TransferDirection::Receive,
                            phase: TransferPhase::Transferring,
                            name: Some(offer.name.clone()),
                            bytes_done: written,
                            bytes_total: offer.total_bytes,
                            bytes_per_sec: bps,
                            eta_secs: eta,
                            fraction: frac,
                            path: Some(path.display().to_string()),
                        });
                    }
                    file.flush().await?;
                }
                FrameType::Done => break,
                other => {
                    return Err(TransferError::Protocol(ProtocolError::UnexpectedFrame {
                        expected: FrameType::Meta,
                        got: other,
                    }));
                }
            }
        }
        let avg = folder_rate.average_bps(written);
        let elapsed = folder_rate.started_elapsed_secs();
        self.progress.emit(Progress {
            transfer_id: offer.transfer_id,
            direction: TransferDirection::Receive,
            phase: TransferPhase::Done,
            name: Some(offer.name.clone()),
            bytes_done: written,
            bytes_total: offer.total_bytes.or(Some(written)),
            bytes_per_sec: Some(avg),
            eta_secs: Some(0.0),
            fraction: Some(1.0),
            path: Some(root.display().to_string()),
        });
        let done = Done {
            transfer_id: offer.transfer_id,
            bytes_written: written,
        };
        framed
            .write_frame(&Frame::encode_msg(FrameType::Done, &done)?)
            .await?;

        Ok(ReceiveOutcome {
            transfer_id: offer.transfer_id,
            kind: TransferItemKind::Folder,
            name: offer.name.clone(),
            bytes_written: written,
            saved_path: Some(root),
            text: None,
            bytes_per_sec: Some(avg),
            elapsed_secs: Some(elapsed),
        })
    }
}

fn safe_join(base: &Path, relative: &str) -> Result<PathBuf, TransferError> {
    let relative = relative.replace('\\', "/");
    let relative = relative.trim_start_matches('/');
    if relative.is_empty() {
        return Err(TransferError::Rejected("empty path".into()));
    }
    if relative.chars().any(|c| c.is_control()) {
        return Err(TransferError::Rejected(format!("unsafe path: {relative}")));
    }
    let rel = Path::new(relative);
    let mut acc = base.to_path_buf();
    for c in rel.components() {
        use std::path::Component::*;
        match c {
            Normal(s) => {
                let s = s.to_string_lossy();
                if s == ".." || s == "." {
                    return Err(TransferError::Rejected(format!("unsafe path: {relative}")));
                }
                acc.push(s.as_ref());
            }
            CurDir => {}
            Prefix(_) | RootDir | ParentDir => {
                return Err(TransferError::Rejected(format!("unsafe path: {relative}")));
            }
        }
    }
    Ok(acc)
}

fn sanitize_name(name: &str) -> Result<String, TransferError> {
    let name = name.trim().replace(['/', '\\'], "_");
    if name.is_empty() || name == "." || name == ".." {
        return Err(TransferError::Rejected("bad name".into()));
    }
    if name.chars().any(|c| c.is_control()) {
        return Err(TransferError::Rejected("bad name".into()));
    }
    Ok(name)
}

impl MakeService for TransferHandler {
    type Service = TransferHandler;
    type Error = std::convert::Infallible;

    fn make_via_ref(&self, _old: Option<&Self::Service>) -> Result<Self::Service, Self::Error> {
        Ok(self.clone())
    }
}

impl AsyncMakeService for TransferHandler {
    type Service = TransferHandler;
    type Error = std::convert::Infallible;

    async fn make_via_ref(
        &self,
        _old: Option<&Self::Service>,
    ) -> Result<Self::Service, Self::Error> {
        Ok(self.clone())
    }
}
