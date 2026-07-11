//! FactoryStack assembly (monolake style).
//!
//! Server accept path (inner → outer):
//!
//! 1. [`TransferHandler`]  — loops Offers until EOF (long-lived link)
//! 2. [`PassiveSessionService`] — Hello once
//! 3. [`ContextService`]
//! 4. `(TcpStream, SocketAddr)`
#![allow(unsafe_op_in_unsafe_fn)]

use std::{fmt::Debug, sync::Arc};

use rsend_core::context::PeerAddr;
use rsend_services::{
    context::ContextService,
    session::{LocalDevice, PassiveSessionService},
    transfer::{ProgressBus, ReceiveOutcome, TransferHandler, TransferHandlerConfig},
};
use service_async::{MakeService, Param, Service, stack::FactoryStack};
use tokio::{net::TcpStream, sync::broadcast};

use crate::config::ServerConfig;

certain_map::certain_map! {
    #[derive(Clone)]
    #[full(FullContext)]
    pub struct Context {
        peer_addr: PeerAddr,
    }
}

/// Stack factory config: all [`Param`] slices live here.
#[derive(Clone)]
pub struct StackConfig {
    pub device: LocalDevice,
    pub transfer: TransferHandlerConfig,
    pub progress: Arc<ProgressBus>,
    pub on_receive: broadcast::Sender<ReceiveOutcome>,
}

impl Param<LocalDevice> for StackConfig {
    fn param(&self) -> LocalDevice {
        self.device.clone()
    }
}

impl From<&ServerConfig> for StackConfig {
    fn from(cfg: &ServerConfig) -> Self {
        let (on_receive, _) = broadcast::channel(64);
        Self {
            device: LocalDevice {
                name: cfg.device_name.clone(),
            },
            transfer: TransferHandlerConfig {
                save_dir: cfg.save_dir.clone(),
                auto_accept: cfg.auto_accept,
                auth_token: cfg.auth_token.clone(),
                accept_gate: cfg.accept_gate.clone(),
            },
            progress: Arc::new(ProgressBus::new(64)),
            on_receive,
        }
    }
}

/// Sync make helper for simple CLI path.
pub fn make_server_service(
    config: StackConfig,
) -> Result<
    impl Service<(TcpStream, std::net::SocketAddr), Error = impl Debug + Send> + Send,
    impl Debug + Send,
> {
    let progress = config.progress.clone();
    let transfer_cfg = config.transfer.clone();
    let on_receive = config.on_receive.clone();

    let stacks = FactoryStack::new(config)
        .replace(TransferHandler::factory(
            transfer_cfg,
            progress,
            Some(on_receive),
        ))
        .push(PassiveSessionService::layer())
        .check_make_svc::<(TcpStream, FullContext)>()
        .push(ContextService::<Context, _>::layer())
        .check_make_svc::<(TcpStream, std::net::SocketAddr)>();

    MakeService::make(&stacks.into_inner())
}
