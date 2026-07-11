//! Server facade: listen + accept loop (long-lived peer sessions).
//!
//! Connection handlers run on a current-thread runtime + [`LocalSet`] because
//! `service-async` RPITIT futures are not `Send` (monolake heritage). The outer
//! multi-thread Tokio runtime only receives [`ServerEvent`]s via channels.

use std::sync::Arc;

use anyhow::Context as _;
use rsend_core::{
    transport::{AcceptConn, Endpoint, Transport},
    types::Progress,
};
use rsend_services::{
    lan::LanTcpTransport,
    transfer::{ProgressBus, ReceiveOutcome},
};
use service_async::Service;
use tokio::{
    sync::{broadcast, mpsc},
    task::LocalSet,
};
use tracing::{error, info};

use crate::{
    config::ServerConfig,
    factory::{make_server_service, StackConfig},
};

/// Events pushed to CLI / UI subscribers.
#[derive(Debug, Clone)]
pub enum ServerEvent {
    Listening { addr: String },
    PeerConnected { peer: String },
    PeerDisconnected { peer: String },
    Received(ReceiveOutcome),
    Progress(Progress),
    Error { message: String },
}

/// Running receiver.
pub struct RsendServer {
    shutdown_tx: mpsc::Sender<()>,
    events_tx: broadcast::Sender<ServerEvent>,
    progress: Arc<ProgressBus>,
    local_addr: String,
    _driver: std::thread::JoinHandle<()>,
}

impl RsendServer {
    /// Bind and spawn the accept loop on a dedicated thread.
    pub async fn start(cfg: ServerConfig) -> anyhow::Result<Self> {
        let stack_cfg = StackConfig::from(&cfg);
        let progress = stack_cfg.progress.clone();
        let on_receive = stack_cfg.on_receive.clone();

        // Bind on the caller's runtime so we can report the local address immediately.
        let transport = LanTcpTransport::new();
        let endpoint = Endpoint::lan(cfg.bind.ip().to_string(), cfg.bind.port());
        let listener = transport.listen(&endpoint).await.context("listen")?;
        let local_addr = listener
            .local_addr()
            .map(|a| a.to_string())
            .unwrap_or_else(|_| cfg.bind.to_string());

        let (events_tx, _) = broadcast::channel(64);
        let (shutdown_tx, shutdown_rx) = mpsc::channel::<()>(1);

        let _ = events_tx.send(ServerEvent::Listening {
            addr: local_addr.clone(),
        });
        info!(%local_addr, "rsend server listening");

        let events_tx2 = events_tx.clone();
        let progress2 = progress.clone();

        let driver = std::thread::Builder::new()
            .name("rsend-accept".into())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .expect("current_thread runtime");
                let local = LocalSet::new();
                rt.block_on(local.run_until(async move {
                    let svc = match make_server_service(stack_cfg) {
                        Ok(s) => RcService::new(s),
                        Err(e) => {
                            let _ = events_tx2.send(ServerEvent::Error {
                                message: format!("make service: {e:?}"),
                            });
                            return;
                        }
                    };
                    let mut shutdown_rx = shutdown_rx;
                    let mut progress_rx = progress2.subscribe();
                    let mut on_receive_rx = on_receive.subscribe();
                    loop {
                        tokio::select! {
                            _ = shutdown_rx.recv() => break,
                            prog = progress_rx.recv() => {
                                if let Ok(p) = prog {
                                    let _ = events_tx2.send(ServerEvent::Progress(p));
                                }
                            }
                            outcome = on_receive_rx.recv() => {
                                if let Ok(o) = outcome {
                                    info!(
                                        id = %o.transfer_id,
                                        name = %o.name,
                                        bytes = o.bytes_written,
                                        "transfer received"
                                    );
                                    let _ = events_tx2.send(ServerEvent::Received(o));
                                }
                            }
                            accept = listener.accept() => {
                                match accept {
                                    Ok((stream, peer)) => {
                                        let peer_s = peer.to_string();
                                        let _ = events_tx2.send(ServerEvent::PeerConnected {
                                            peer: peer_s.clone(),
                                        });
                                        let svc = svc.clone();
                                        let events_tx = events_tx2.clone();
                                        tokio::task::spawn_local(async move {
                                            match svc.call((stream, peer)).await {
                                                Ok(()) => info!(%peer_s, "peer session ended"),
                                                Err(e) => {
                                                    error!(%peer_s, error = %e, "session error");
                                                    let _ = events_tx.send(ServerEvent::Error {
                                                        message: e,
                                                    });
                                                }
                                            }
                                            let _ = events_tx.send(ServerEvent::PeerDisconnected {
                                                peer: peer_s,
                                            });
                                        });
                                    }
                                    Err(e) => {
                                        let _ = events_tx2.send(ServerEvent::Error {
                                            message: e.to_string(),
                                        });
                                    }
                                }
                            }
                        }
                    }
                }));
            })
            .context("spawn accept thread")?;

        Ok(Self {
            shutdown_tx,
            events_tx,
            progress,
            local_addr,
            _driver: driver,
        })
    }

    pub fn local_addr(&self) -> &str {
        &self.local_addr
    }

    pub fn subscribe(&self) -> broadcast::Receiver<ServerEvent> {
        self.events_tx.subscribe()
    }

    pub fn progress_bus(&self) -> Arc<ProgressBus> {
        Arc::clone(&self.progress)
    }

    pub async fn shutdown(self) -> anyhow::Result<()> {
        let _ = self.shutdown_tx.send(()).await;
        Ok(())
    }
}

#[derive(Clone)]
struct RcService {
    inner: std::rc::Rc<dyn LocalSession>,
}

trait LocalSession {
    fn call(
        &self,
        req: (tokio::net::TcpStream, std::net::SocketAddr),
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + '_>>;
}

struct ServiceBox<S>(S);

impl<S> LocalSession for ServiceBox<S>
where
    S: Service<(tokio::net::TcpStream, std::net::SocketAddr)>,
    S::Error: std::fmt::Debug,
{
    fn call(
        &self,
        req: (tokio::net::TcpStream, std::net::SocketAddr),
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + '_>> {
        Box::pin(async move {
            self.0
                .call(req)
                .await
                .map(|_| ())
                .map_err(|e| format!("{e:?}"))
        })
    }
}

impl RcService {
    fn new<S>(svc: S) -> Self
    where
        S: Service<(tokio::net::TcpStream, std::net::SocketAddr)> + 'static,
        S::Error: std::fmt::Debug,
    {
        Self {
            inner: std::rc::Rc::new(ServiceBox(svc)),
        }
    }

    async fn call(
        &self,
        req: (tokio::net::TcpStream, std::net::SocketAddr),
    ) -> Result<(), String> {
        self.inner.call(req).await
    }
}
