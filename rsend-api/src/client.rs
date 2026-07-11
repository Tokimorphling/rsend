//! Client facade with long-lived peer links and send-side progress.

use std::{
    collections::HashMap,
    path::{Path, PathBuf},
    sync::Arc,
    time::Instant,
};

use anyhow::{bail, Context as _};
use rsend_core::{
    protocol::{
        Accept, Done, Frame, FrameType, Hello, ItemMeta, Offer, PROTOCOL_VERSION, TextPayload,
    },
    transport::{Endpoint, Transport},
    types::{
        Progress, RateMeter, TransferDirection, TransferId, TransferItemKind, TransferPhase,
    },
};
use rsend_services::{codec::FramedConn, lan::LanTcpTransport};
use tokio::{
    fs::File,
    io::AsyncReadExt,
    net::TcpStream,
    sync::{broadcast, Mutex},
};
use tracing::info;
use walkdir::WalkDir;

use crate::config::ClientConfig;

/// Peer dial target.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Peer {
    pub host: String,
    pub port: u16,
}

impl Peer {
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        Self {
            host: host.into(),
            port,
        }
    }

    pub fn endpoint(&self) -> Endpoint {
        Endpoint::lan(self.host.clone(), self.port)
    }

    pub fn key(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }
}

/// Outbound transfer client with connection pool (one long link per peer).
#[derive(Clone)]
pub struct RsendClient {
    cfg: ClientConfig,
    links: Arc<Mutex<HashMap<String, FramedConn<TcpStream>>>>,
    progress: broadcast::Sender<Progress>,
}

impl RsendClient {
    pub fn new(cfg: ClientConfig) -> Self {
        let (progress, _) = broadcast::channel(64);
        Self {
            cfg,
            links: Arc::new(Mutex::new(HashMap::new())),
            progress,
        }
    }

    pub fn subscribe_progress(&self) -> broadcast::Receiver<Progress> {
        self.progress.subscribe()
    }

    fn emit(&self, p: Progress) {
        let _ = self.progress.send(p);
    }

    /// Explicitly open (or refresh) a long-lived link to peer.
    pub async fn connect(&self, peer: &Peer) -> anyhow::Result<()> {
        let mut map = self.links.lock().await;
        let key = peer.key();
        if map.contains_key(&key) {
            return Ok(());
        }
        let framed = self.dial_handshake(peer).await?;
        map.insert(key, framed);
        info!(peer = %peer.key(), "long link established");
        Ok(())
    }

    pub async fn disconnect(&self, peer: &Peer) {
        self.links.lock().await.remove(&peer.key());
    }

    pub async fn send_text(
        &self,
        peer: &Peer,
        text: impl Into<String>,
    ) -> anyhow::Result<TransferId> {
        let text = text.into();
        let mut map = self.links.lock().await;
        let framed = self.ensure_link(&mut map, peer).await?;

        let result = async {
            let id = TransferId::new();
            let n = text.len() as u64;
            self.emit(Progress {
                transfer_id: id,
                direction: TransferDirection::Send,
                phase: TransferPhase::Negotiating,
                name: Some("clipboard.txt".into()),
                bytes_done: 0,
                bytes_total: Some(n),
                bytes_per_sec: None,
                eta_secs: None,
                fraction: Some(0.0),
                path: None,
            });
            let offer = Offer {
                transfer_id: id,
                kind: TransferItemKind::Text,
                name: "clipboard.txt".into(),
                total_bytes: Some(n),
                auth_token: self.cfg.auth_token.clone(),
            };
            offer_and_wait_accept(framed, &offer).await?;
            let payload = TextPayload {
                transfer_id: id,
                text,
            };
            framed
                .write_frame(&Frame::encode_msg(FrameType::Text, &payload)?)
                .await?;
            let _done = framed.read_frame_ty(FrameType::Done).await?;
            self.emit(Progress {
                transfer_id: id,
                direction: TransferDirection::Send,
                phase: TransferPhase::Done,
                name: Some("clipboard.txt".into()),
                bytes_done: n,
                bytes_total: Some(n),
                bytes_per_sec: None,
                eta_secs: Some(0.0),
                fraction: Some(1.0),
                path: None,
            });
            info!(%id, "text sent");
            Ok(id)
        }
        .await;

        if result.is_err() {
            map.remove(&peer.key());
        }
        result
    }

    pub async fn send_file(
        &self,
        peer: &Peer,
        path: impl AsRef<Path>,
    ) -> anyhow::Result<TransferId> {
        let path = path.as_ref();
        let meta = tokio::fs::metadata(path).await.context("stat file")?;
        if !meta.is_file() {
            bail!("not a file: {}", path.display());
        }
        let name = path
            .file_name()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_else(|| "file.bin".into());
        let size = meta.len();
        let path_str = path.display().to_string();

        let mut map = self.links.lock().await;
        let framed = self.ensure_link(&mut map, peer).await?;

        let result = async {
            let id = TransferId::new();
            self.emit(Progress {
                transfer_id: id,
                direction: TransferDirection::Send,
                phase: TransferPhase::Negotiating,
                name: Some(name.clone()),
                bytes_done: 0,
                bytes_total: Some(size),
                bytes_per_sec: None,
                eta_secs: None,
                fraction: Some(0.0),
                path: Some(path_str.clone()),
            });
            let offer = Offer {
                transfer_id: id,
                kind: TransferItemKind::File,
                name: name.clone(),
                total_bytes: Some(size),
                auth_token: self.cfg.auth_token.clone(),
            };
            offer_and_wait_accept(framed, &offer).await?;

            let item = ItemMeta {
                transfer_id: id,
                relative_path: name.clone(),
                size,
                is_dir: false,
                mtime_secs: None,
            };
            framed
                .write_frame(&Frame::encode_msg(FrameType::Meta, &item)?)
                .await?;

            let mut file = File::open(path).await?;
            let mut buf = vec![0u8; self.cfg.chunk_size];
            let mut sent = 0u64;
            let mut rate = RateMeter::new();
            let start = Instant::now();
            loop {
                let n = file.read(&mut buf).await?;
                if n == 0 {
                    break;
                }
                framed
                    .write_frame(&Frame::new(FrameType::Chunk, buf[..n].to_vec()))
                    .await?;
                sent += n as u64;
                let (bps, eta, frac) = rate.sample(sent, Some(size));
                self.emit(Progress {
                    transfer_id: id,
                    direction: TransferDirection::Send,
                    phase: TransferPhase::Transferring,
                    name: Some(name.clone()),
                    bytes_done: sent,
                    bytes_total: Some(size),
                    bytes_per_sec: bps,
                    eta_secs: eta,
                    fraction: frac,
                    path: Some(path_str.clone()),
                });
            }
            framed
                .write_frame(&Frame::encode_msg(
                    FrameType::Done,
                    &Done {
                        transfer_id: id,
                        bytes_written: sent,
                    },
                )?)
                .await?;
            let _ack = framed.read_frame_ty(FrameType::Done).await?;
            let avg = rate.average_bps(sent);
            self.emit(Progress {
                transfer_id: id,
                direction: TransferDirection::Send,
                phase: TransferPhase::Done,
                name: Some(name.clone()),
                bytes_done: sent,
                bytes_total: Some(size),
                bytes_per_sec: Some(avg),
                eta_secs: Some(0.0),
                fraction: Some(1.0),
                path: Some(path_str),
            });
            info!(%id, bytes = sent, elapsed = ?start.elapsed(), "file sent");
            Ok(id)
        }
        .await;

        if result.is_err() {
            map.remove(&peer.key());
        }
        result
    }

    pub async fn send_folder(
        &self,
        peer: &Peer,
        path: impl AsRef<Path>,
    ) -> anyhow::Result<TransferId> {
        let root = path.as_ref();
        if !root.is_dir() {
            bail!("not a directory: {}", root.display());
        }
        let name = root
            .file_name()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_else(|| "folder".into());

        let mut total = 0u64;
        let mut entries: Vec<(PathBuf, bool, u64)> = Vec::new();
        for entry in WalkDir::new(root)
            .follow_links(false)
            .into_iter()
            .filter_map(Result::ok)
        {
            if entry.path_is_symlink() {
                continue;
            }
            let p = entry.path().to_path_buf();
            let rel = match p.strip_prefix(root) {
                Ok(r) if r.as_os_str().is_empty() => continue, // skip folder root itself
                Ok(r) => r.to_path_buf(),
                Err(_) => continue,
            };
            if entry.file_type().is_dir() {
                entries.push((rel, true, 0));
            } else if entry.file_type().is_file() {
                let len = entry.metadata().map(|m| m.len()).unwrap_or(0);
                total += len;
                entries.push((rel, false, len));
            }
        }

        let mut map = self.links.lock().await;
        let framed = self.ensure_link(&mut map, peer).await?;

        let result = async {
            let id = TransferId::new();
            self.emit(Progress {
                transfer_id: id,
                direction: TransferDirection::Send,
                phase: TransferPhase::Negotiating,
                name: Some(name.clone()),
                bytes_done: 0,
                bytes_total: Some(total),
                bytes_per_sec: None,
                eta_secs: None,
                fraction: Some(0.0),
                path: Some(root.display().to_string()),
            });
            let offer = Offer {
                transfer_id: id,
                kind: TransferItemKind::Folder,
                name: name.clone(),
                total_bytes: Some(total),
                auth_token: self.cfg.auth_token.clone(),
            };
            offer_and_wait_accept(framed, &offer).await?;

            let mut sent = 0u64;
            let mut rate = RateMeter::new();
            for (rel, is_dir, size) in entries {
                let rel_str = rel.to_string_lossy().replace('\\', "/");
                let meta = ItemMeta {
                    transfer_id: id,
                    relative_path: rel_str.clone(),
                    size,
                    is_dir,
                    mtime_secs: None,
                };
                framed
                    .write_frame(&Frame::encode_msg(FrameType::Meta, &meta)?)
                    .await?;
                if is_dir {
                    continue;
                }
                let full = root.join(&rel);
                let mut file = File::open(&full).await?;
                let mut buf = vec![0u8; self.cfg.chunk_size];
                let mut file_sent = 0u64;
                while file_sent < size {
                    let n = file.read(&mut buf).await?;
                    if n == 0 {
                        break;
                    }
                    framed
                        .write_frame(&Frame::new(FrameType::Chunk, buf[..n].to_vec()))
                        .await?;
                    file_sent += n as u64;
                    sent += n as u64;
                    let (bps, eta, frac) = rate.sample(sent, Some(total));
                    self.emit(Progress {
                        transfer_id: id,
                        direction: TransferDirection::Send,
                        phase: TransferPhase::Transferring,
                        name: Some(name.clone()),
                        bytes_done: sent,
                        bytes_total: Some(total),
                        bytes_per_sec: bps,
                        eta_secs: eta,
                        fraction: frac,
                        path: Some(rel_str.clone()),
                    });
                }
            }

            framed
                .write_frame(&Frame::encode_msg(
                    FrameType::Done,
                    &Done {
                        transfer_id: id,
                        bytes_written: sent,
                    },
                )?)
                .await?;
            let _ack = framed.read_frame_ty(FrameType::Done).await?;
            let avg = rate.average_bps(sent);
            self.emit(Progress {
                transfer_id: id,
                direction: TransferDirection::Send,
                phase: TransferPhase::Done,
                name: Some(name),
                bytes_done: sent,
                bytes_total: Some(total),
                bytes_per_sec: Some(avg),
                eta_secs: Some(0.0),
                fraction: Some(1.0),
                path: Some(root.display().to_string()),
            });
            info!(%id, bytes = sent, "folder sent");
            Ok(id)
        }
        .await;

        if result.is_err() {
            map.remove(&peer.key());
        }
        result
    }

    async fn ensure_link<'a>(
        &self,
        map: &'a mut HashMap<String, FramedConn<TcpStream>>,
        peer: &Peer,
    ) -> anyhow::Result<&'a mut FramedConn<TcpStream>> {
        let key = peer.key();
        if !map.contains_key(&key) {
            let framed = self.dial_handshake(peer).await?;
            map.insert(key.clone(), framed);
            info!(peer = %key, "long link established");
        }
        Ok(map.get_mut(&key).expect("just inserted"))
    }

    async fn dial_handshake(&self, peer: &Peer) -> anyhow::Result<FramedConn<TcpStream>> {
        let transport = LanTcpTransport::new();
        let stream = tokio::time::timeout(self.cfg.connect_timeout, transport.dial(&peer.endpoint()))
            .await
            .context("connect timeout")?
            .context("dial")?;

        let mut framed = FramedConn::new(stream);
        let hello = Hello::local(self.cfg.device_name.clone());
        framed
            .write_frame(&Frame::encode_msg(FrameType::Hello, &hello)?)
            .await?;
        let ack = framed.read_frame_ty(FrameType::HelloAck).await?;
        let peer_hello: Hello = ack.decode_as()?;
        if peer_hello.version != PROTOCOL_VERSION {
            bail!(
                "protocol version mismatch: peer={} local={}",
                peer_hello.version,
                PROTOCOL_VERSION
            );
        }
        Ok(framed)
    }
}

async fn offer_and_wait_accept(
    framed: &mut FramedConn<TcpStream>,
    offer: &Offer,
) -> anyhow::Result<()> {
    framed
        .write_frame(&Frame::encode_msg(FrameType::Offer, offer)?)
        .await?;
    let resp = framed.read_frame().await?;
    match resp.ty {
        FrameType::Accept => {
            let _: Accept = resp.decode_as()?;
            Ok(())
        }
        FrameType::Reject => {
            let reason = resp
                .decode_as::<rsend_core::protocol::Reject>()
                .map(|r| r.reason)
                .unwrap_or_else(|_| "rejected".into());
            bail!("peer rejected: {reason}")
        }
        other => bail!("unexpected frame after offer: {other:?}"),
    }
}
