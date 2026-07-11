//! Tauri shell over `rsend-api`.

use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::Mutex,
    time::Duration,
};

use rsend_api::{
    default_device_name, default_save_dir, mdns_browse, random_device_name, scan_subnet,
    ClientConfig, MdnsAdvertiser, Peer, RsendClient, RsendServer, ScanOptions, ServerConfig,
    ServerEvent,
};
use serde::Serialize;
use tauri::{AppHandle, Emitter, State};

struct Running {
    server: RsendServer,
    _mdns: Option<MdnsAdvertiser>,
}

struct AppState {
    running: Mutex<Option<Running>>,
}

#[derive(Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum UiEvent {
    Listening { addr: String },
    PeerConnected { peer: String },
    PeerDisconnected { peer: String },
    Received {
        name: String,
        kind: String,
        bytes: u64,
        path: Option<String>,
        text: Option<String>,
        bytes_per_sec: Option<f64>,
        elapsed_secs: Option<f64>,
    },
    Progress {
        transfer_id: String,
        direction: String,
        phase: String,
        name: Option<String>,
        bytes_done: u64,
        bytes_total: Option<u64>,
        bytes_per_sec: Option<f64>,
        eta_secs: Option<f64>,
        fraction: Option<f64>,
        path: Option<String>,
    },
    Error { message: String },
    Log { message: String },
}

#[derive(Clone, Serialize)]
struct PeerInfo {
    name: String,
    host: String,
    port: u16,
    addrs: Vec<String>,
    /// Best address to pass to send commands.
    target: String,
}

#[derive(Clone, Serialize)]
struct ScanHit {
    addr: String,
    rtt_ms: u64,
}

fn progress_to_ui(p: rsend_core::types::Progress) -> UiEvent {
    UiEvent::Progress {
        transfer_id: p.transfer_id.to_string(),
        direction: format!("{:?}", p.direction).to_ascii_lowercase(),
        phase: format!("{:?}", p.phase).to_ascii_lowercase(),
        name: p.name,
        bytes_done: p.bytes_done,
        bytes_total: p.bytes_total,
        bytes_per_sec: p.bytes_per_sec,
        eta_secs: p.eta_secs,
        fraction: p.fraction,
        path: p.path,
    }
}

fn map_event(ev: ServerEvent) -> UiEvent {
    match ev {
        ServerEvent::Listening { addr } => UiEvent::Listening { addr },
        ServerEvent::PeerConnected { peer } => UiEvent::PeerConnected { peer },
        ServerEvent::PeerDisconnected { peer } => UiEvent::PeerDisconnected { peer },
        ServerEvent::Received(o) => UiEvent::Received {
            name: o.name,
            kind: format!("{:?}", o.kind),
            bytes: o.bytes_written,
            path: o.saved_path.map(|p| p.display().to_string()),
            text: o.text,
            bytes_per_sec: o.bytes_per_sec,
            elapsed_secs: o.elapsed_secs,
        },
        ServerEvent::Progress(p) => progress_to_ui(p),
        ServerEvent::Error { message } => UiEvent::Error { message },
    }
}


#[tauri::command]
async fn start_listening(
    app: AppHandle,
    state: State<'_, AppState>,
    bind: String,
    dir: String,
    name: Option<String>,
    pin: Option<String>,
    mdns: bool,
) -> Result<String, String> {
    {
        let guard = state.running.lock().map_err(|e| e.to_string())?;
        if guard.is_some() {
            return Err("already listening".into());
        }
    }

    let bind: SocketAddr = bind.parse().map_err(|e| format!("bad bind: {e}"))?;
    let device_name = name.unwrap_or_else(default_device_name);
    let save_dir = resolve_save_dir(&dir)?;
    let cfg = ServerConfig {
        bind,
        save_dir,
        device_name: device_name.clone(),
        auto_accept: true,
        auth_token: pin.filter(|s| !s.is_empty()),
        accept_gate: None,
        ..ServerConfig::default()
    };

    let server = RsendServer::start(cfg)
        .await
        .map_err(|e| format!("start: {e:#}"))?;
    let addr = server.local_addr().to_string();

    let mut events = server.subscribe();
    let app2 = app.clone();
    tauri::async_runtime::spawn(async move {
        loop {
            match events.recv().await {
                Ok(ev) => {
                    let _ = app2.emit("rsend://event", map_event(ev));
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(_) => break,
            }
        }
    });

    let mdns_guard = if mdns {
        let instance = format!("rsend-{}", std::process::id());
        match MdnsAdvertiser::start(&instance, bind.port(), &device_name) {
            Ok(adv) => Some(adv),
            Err(e) => {
                let _ = app.emit(
                    "rsend://event",
                    UiEvent::Log {
                        message: format!("mDNS unavailable: {e}"),
                    },
                );
                None
            }
        }
    } else {
        None
    };

    let mut guard = state.running.lock().map_err(|e| e.to_string())?;
    *guard = Some(Running {
        server,
        _mdns: mdns_guard,
    });

    let _ = app.emit(
        "rsend://event",
        UiEvent::Log {
            message: format!("listening on {addr}"),
        },
    );
    Ok(addr)
}

#[tauri::command]
async fn stop_listening(state: State<'_, AppState>) -> Result<(), String> {
    let running = {
        let mut guard = state.running.lock().map_err(|e| e.to_string())?;
        guard.take()
    };
    if let Some(running) = running {
        running
            .server
            .shutdown()
            .await
            .map_err(|e| format!("shutdown: {e:#}"))?;
    }
    Ok(())
}

#[tauri::command]
fn is_listening(state: State<'_, AppState>) -> Result<bool, String> {
    Ok(state
        .running
        .lock()
        .map_err(|e| e.to_string())?
        .is_some())
}

#[tauri::command]
async fn list_peers(seconds: Option<u64>) -> Result<Vec<PeerInfo>, String> {
    let secs = seconds.unwrap_or(3);
    let peers = mdns_browse(Duration::from_secs(secs))
        .await
        .map_err(|e| format!("mdns: {e:#}"))?;
    Ok(peers
        .into_iter()
        .map(|p| {
            let ip = p
                .addrs
                .iter()
                .find(|a| a.is_ipv4())
                .or_else(|| p.addrs.first())
                .map(|a| a.to_string())
                .unwrap_or_else(|| p.host.clone());
            let target = format!("{ip}:{}", p.port);
            PeerInfo {
                name: p.name,
                host: p.host,
                port: p.port,
                addrs: p.addrs.iter().map(|a| a.to_string()).collect(),
                target,
            }
        })
        .collect())
}

#[tauri::command]
async fn scan_range(range: String, port: Option<u16>) -> Result<Vec<ScanHit>, String> {
    let port = port.unwrap_or(51888);
    let found = scan_subnet(
        &range,
        ScanOptions {
            port,
            timeout: Duration::from_millis(250),
            concurrency: 64,
        },
    )
    .await
    .map_err(|e| format!("scan: {e:#}"))?;
    Ok(found
        .into_iter()
        .map(|p| ScanHit {
            addr: p.addr.to_string(),
            rtt_ms: p.rtt.as_millis() as u64,
        })
        .collect())
}

fn parse_peer(s: &str) -> Result<Peer, String> {
    if let Ok(addr) = s.parse::<SocketAddr>() {
        return Ok(Peer::new(addr.ip().to_string(), addr.port()));
    }
    let (host, port) = match s.rsplit_once(':') {
        Some((h, p)) if p.chars().all(|c| c.is_ascii_digit()) => {
            (h.to_string(), p.parse().map_err(|e| format!("port: {e}"))?)
        }
        _ => (s.to_string(), 51888),
    };
    Ok(Peer::new(host, port))
}

fn make_client(pin: Option<String>, name: Option<String>) -> RsendClient {
    let mut cfg = ClientConfig {
        auth_token: pin.filter(|s| !s.is_empty()),
        ..ClientConfig::default()
    };
    if let Some(name) = name.filter(|s| !s.is_empty()) {
        cfg.device_name = name;
    }
    RsendClient::new(cfg)
}

async fn with_send_progress<F, Fut>(
    app: AppHandle,
    client: RsendClient,
    work: F,
) -> Result<String, String>
where
    F: FnOnce(RsendClient) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<rsend_core::types::TransferId>>,
{
    let mut rx = client.subscribe_progress();
    let app2 = app.clone();
    let pump = tauri::async_runtime::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(p) => {
                    let _ = app2.emit("rsend://event", progress_to_ui(p));
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(_) => break,
            }
        }
    });
    let result = work(client).await;
    pump.abort();
    match result {
        Ok(id) => Ok(id.to_string()),
        Err(e) => Err(format!("{e:#}")),
    }
}

#[tauri::command]
async fn send_file(
    app: AppHandle,
    peer: String,
    path: String,
    pin: Option<String>,
    name: Option<String>,
) -> Result<String, String> {
    let client = make_client(pin, name);
    let peer = parse_peer(&peer)?;
    let path = PathBuf::from(path);
    with_send_progress(app, client, move |c| async move { c.send_file(&peer, path).await })
        .await
}

#[tauri::command]
async fn send_folder(
    app: AppHandle,
    peer: String,
    path: String,
    pin: Option<String>,
    name: Option<String>,
) -> Result<String, String> {
    let client = make_client(pin, name);
    let peer = parse_peer(&peer)?;
    let path = PathBuf::from(path);
    with_send_progress(app, client, move |c| async move {
        c.send_folder(&peer, path).await
    })
    .await
}

#[tauri::command]
async fn send_text(
    app: AppHandle,
    peer: String,
    text: String,
    pin: Option<String>,
    name: Option<String>,
) -> Result<String, String> {
    let client = make_client(pin, name);
    let peer = parse_peer(&peer)?;
    with_send_progress(app, client, move |c| async move { c.send_text(&peer, text).await })
        .await
}

#[tauri::command]
fn cmd_default_device_name() -> String {
    default_device_name()
}

#[tauri::command]
fn random_name() -> String {
    random_device_name()
}

#[tauri::command]
fn default_download_dir() -> String {
    default_save_dir().display().to_string()
}

#[tauri::command]
fn open_save_dir(dir: String) -> Result<(), String> {
    let path = resolve_save_dir(&dir)?;
    open_path_in_file_manager(&path)
}

fn open_path_in_file_manager(path: &std::path::Path) -> Result<(), String> {
    let status = {
        #[cfg(target_os = "macos")]
        {
            std::process::Command::new("open").arg(path).status()
        }
        #[cfg(target_os = "windows")]
        {
            std::process::Command::new("explorer").arg(path).status()
        }
        #[cfg(all(unix, not(target_os = "macos")))]
        {
            std::process::Command::new("xdg-open").arg(path).status()
        }
        #[cfg(not(any(target_os = "macos", target_os = "windows", all(unix, not(target_os = "macos")))))]
        {
            let _ = path;
            return Err("open folder not supported on this platform".into());
        }
    };
    match status {
        Ok(s) if s.success() => Ok(()),
        Ok(s) => Err(format!("open folder exited with {s}")),
        Err(e) => Err(format!("open folder: {e}")),
    }
}

fn resolve_save_dir(dir: &str) -> Result<PathBuf, String> {
    let raw = dir.trim();
    let path = if raw.is_empty() || raw == "." {
        default_save_dir()
    } else {
        PathBuf::from(raw)
    };
    std::fs::create_dir_all(&path).map_err(|e| {
        format!(
            "cannot create save dir {}: {e} (try your Downloads folder)",
            path.display()
        )
    })?;
    // quick writability probe
    let probe = path.join(".rsend-write-test");
    match std::fs::write(&probe, b"ok") {
        Ok(()) => {
            let _ = std::fs::remove_file(&probe);
        }
        Err(e) => {
            return Err(format!(
                "save dir not writable {}: {e}",
                path.display()
            ));
        }
    }
    Ok(path)
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "rsend=info,rsend_ui=info".into()),
        )
        .try_init();

    tauri::Builder::default()
        .plugin(tauri_plugin_opener::init())
        .plugin(tauri_plugin_dialog::init())
        .manage(AppState {
            running: Mutex::new(None),
        })
        .invoke_handler(tauri::generate_handler![
            start_listening,
            stop_listening,
            is_listening,
            list_peers,
            scan_range,
            send_file,
            send_folder,
            send_text,
            cmd_default_device_name,
            random_name,
            default_download_dir,
            open_save_dir,
        ])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
