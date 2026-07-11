//! rsend CLI — both devices run `start` (listen), then either can `send` to the other.
//!
//! Typical two-phone / two-laptop flow:
//!
//! ```text
//! # Device A
//! rsend start --dir ~/Downloads
//!
//! # Device B
//! rsend start --dir ~/Downloads
//!
//! # Either side (other terminal)
//! rsend peers
//! rsend send 192.168.1.20 ./photo.jpg
//! rsend text 192.168.1.20 "hello"
//! rsend folder 192.168.1.20 ./docs
//! ```
//!
//! `start` = always-on receiver + mDNS advertise.
//! `send` / `text` / `folder` = outbound; peer must be running `start`.

use std::{
    io::{self, Write},
    net::SocketAddr,
    path::PathBuf,
    time::Duration,
};

use clap::{Parser, Subcommand};
use rsend_api::{
    default_save_dir, mdns_browse, scan_subnet, AcceptGate, ClientConfig, MdnsAdvertiser, Peer,
    RelayBackend, RelayClient, RelayTransferOpts, RoomId, RsendClient, RsendServer, ScanOptions,
    ServerConfig, ServerEvent,
};
use rsend_core::types::Progress;
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "rsend",
    version,
    about = "LAN transfer: both sides run `start`, then either sends to the other"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// Run as a peer: listen for incoming transfers (run this on BOTH devices)
    #[command(alias = "serve")]
    Start {
        #[arg(long, default_value = "0.0.0.0:51888")]
        bind: SocketAddr,
        /// Where to save received files (default: user Downloads)
        #[arg(long)]
        dir: Option<PathBuf>,
        #[arg(long)]
        name: Option<String>,
        /// Shared PIN; peer must pass the same `--pin` when sending
        #[arg(long)]
        pin: Option<String>,
        /// Ask y/N before each receive
        #[arg(long, default_value_t = false)]
        confirm: bool,
        /// Do not advertise via mDNS
        #[arg(long, default_value_t = false)]
        no_mdns: bool,
    },
    /// List nearby peers (mDNS). Optional: also TCP-scan a subnet.
    Peers {
        #[arg(long, default_value_t = 3)]
        seconds: u64,
        /// e.g. 192.168.1.0/24 — TCP probe port 51888
        #[arg(long)]
        scan: Option<String>,
        #[arg(long, default_value_t = 51888)]
        port: u16,
    },
    /// Send a file to a peer that is running `start`
    Send {
        /// host, host:port, or IP from `rsend peers`
        peer: String,
        path: PathBuf,
        #[arg(long)]
        pin: Option<String>,
        #[arg(long)]
        name: Option<String>,
    },
    /// Send a folder
    Folder {
        peer: String,
        path: PathBuf,
        #[arg(long)]
        pin: Option<String>,
        #[arg(long)]
        name: Option<String>,
    },
    /// Send text / clipboard snippet
    Text {
        peer: String,
        text: String,
        #[arg(long)]
        pin: Option<String>,
        #[arg(long)]
        name: Option<String>,
    },
    /// Keep a long TCP link and send multiple items (optional power-user)
    Link {
        peer: String,
        #[arg(long)]
        pin: Option<String>,
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        text: Option<String>,
        #[arg(long)]
        file: Option<PathBuf>,
        #[arg(long, default_value_t = false)]
        no_hold: bool,
    },
    /// Cloud/room relay upload (chunk pipeline; receiver can start mid-upload)
    RelaySend {
        room: String,
        #[arg(long)]
        file: Option<PathBuf>,
        #[arg(long)]
        text: Option<String>,
        #[arg(long, default_value = "/tmp/rsend-relay")]
        store: PathBuf,
        #[arg(long, default_value_t = 262144)]
        chunk_size: usize,
    },
    /// Cloud/room relay download
    RelayRecv {
        room: String,
        #[arg(long, default_value = ".")]
        out: PathBuf,
        #[arg(long, default_value = "/tmp/rsend-relay")]
        store: PathBuf,
        #[arg(long, default_value_t = false)]
        text: bool,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive("rsend=info".parse()?))
        .init();

    match Cli::parse().command {
        Command::Start {
            bind,
            dir,
            name,
            pin,
            confirm,
            no_mdns,
        } => {
            let device_name = name.clone().unwrap_or_else(default_name);
            let (accept_gate, mut accept_rx) = if confirm {
                let (g, rx) = AcceptGate::new(8);
                (Some(g), Some(rx))
            } else {
                (None, None)
            };

            let mut cfg = ServerConfig {
                bind,
                save_dir: dir.unwrap_or_else(default_save_dir),
                device_name: device_name.clone(),
                auto_accept: !confirm,
                auth_token: pin,
                accept_gate,
                ..ServerConfig::default()
            };
            // device_name already set
            let _ = &mut cfg;

            let server = RsendServer::start(cfg).await?;
            let addr = server.local_addr().to_string();
            println!("rsend ready — listening on {addr}");
            println!("other device:  rsend send <this-ip> <file>");
            println!("discover me:   rsend peers");

            let _mdns_guard = if !no_mdns {
                let instance = format!("rsend-{}", std::process::id());
                match MdnsAdvertiser::start(&instance, bind.port(), &device_name) {
                    Ok(adv) => {
                        println!("mDNS: advertising as {device_name:?} port {}", bind.port());
                        Some(adv)
                    }
                    Err(e) => {
                        eprintln!("mDNS unavailable: {e}");
                        None
                    }
                }
            } else {
                None
            };

            // confirm prompts run on a blocking-friendly task
            if let Some(mut rx) = accept_rx.take() {
                tokio::task::spawn_blocking(move || {
                    while let Some(req) = rx.blocking_recv() {
                        let o = &req.offer;
                        print!(
                            "accept {:?} {:?} ({} bytes)? [y/N] ",
                            o.kind,
                            o.name,
                            o.total_bytes
                                .map(|b| b.to_string())
                                .unwrap_or_else(|| "?".into())
                        );
                        let _ = io::stdout().flush();
                        let mut line = String::new();
                        let ok = io::stdin().read_line(&mut line).is_ok()
                            && matches!(line.trim().to_ascii_lowercase().as_str(), "y" | "yes");
                        let _ = req.respond.send(ok);
                    }
                });
            }

            let mut events = server.subscribe();
            loop {
                match events.recv().await {
                    Ok(ServerEvent::Listening { addr }) => println!("bound {addr}"),
                    Ok(ServerEvent::PeerConnected { peer }) => println!("← connected {peer}"),
                    Ok(ServerEvent::PeerDisconnected { peer }) => println!("← closed {peer}"),
                    Ok(ServerEvent::Received(o)) => {
                        println!(
                            "✓ received {} ({:?}) {} bytes {:?}",
                            o.name, o.kind, o.bytes_written, o.saved_path
                        );
                        if let Some(t) = o.text {
                            println!("  text: {t}");
                        }
                    }
                    Ok(ServerEvent::Progress(p)) => print_progress(&p),
                    Ok(ServerEvent::Error { message }) => eprintln!("error: {message}"),
                    Err(_) => break,
                }
            }
        }
        Command::Peers {
            seconds,
            scan,
            port,
        } => {
            println!("looking for rsend peers (mDNS {seconds}s)...");
            let peers = mdns_browse(Duration::from_secs(seconds)).await?;
            if peers.is_empty() {
                println!("(no mDNS peers — is the other side running `rsend start`?)");
            } else {
                for p in &peers {
                    let ip = p
                        .addrs
                        .iter()
                        .find(|a| a.is_ipv4())
                        .or_else(|| p.addrs.first())
                        .map(|a| a.to_string())
                        .unwrap_or_else(|| p.host.clone());
                    println!(
                        "  {}  {}:{}  addrs={:?}",
                        p.name, ip, p.port, p.addrs
                    );
                    println!("    → rsend send {ip}:{} <file>", p.port);
                }
            }
            if let Some(range) = scan {
                println!("TCP scan {range} port={port}...");
                let found = scan_subnet(
                    &range,
                    ScanOptions {
                        port,
                        timeout: Duration::from_millis(250),
                        concurrency: 64,
                    },
                )
                .await?;
                if found.is_empty() {
                    println!("(no open ports in range)");
                } else {
                    for p in found {
                        println!("  {}  rtt={:?}", p.addr, p.rtt);
                        println!("    → rsend send {} <file>", p.addr);
                    }
                }
            }
        }
        Command::Send {
            peer,
            path,
            pin,
            name,
        } => {
            let client = make_client(pin, name);
            let peer = parse_peer(&peer)?;
            println!("sending {} → {}", path.display(), peer.key());
            let id = send_with_progress(&client, client.send_file(&peer, path)).await?;
            println!();
            println!("✓ sent transfer_id={id}");
        }
        Command::Folder {
            peer,
            path,
            pin,
            name,
        } => {
            let client = make_client(pin, name);
            let peer = parse_peer(&peer)?;
            println!("sending folder {} → {}", path.display(), peer.key());
            let id = send_with_progress(&client, client.send_folder(&peer, path)).await?;
            println!();
            println!("✓ sent folder transfer_id={id}");
        }
        Command::Text {
            peer,
            text,
            pin,
            name,
        } => {
            let client = make_client(pin, name);
            let peer = parse_peer(&peer)?;
            let id = send_with_progress(&client, client.send_text(&peer, text)).await?;
            println!();
            println!("✓ sent text transfer_id={id}");
        }
        Command::Link {
            peer,
            pin,
            name,
            text,
            file,
            no_hold,
        } => {
            let client = make_client(pin, name);
            let peer = parse_peer(&peer)?;
            client.connect(&peer).await?;
            println!("linked {}", peer.key());
            if let Some(t) = text {
                let id = send_with_progress(&client, client.send_text(&peer, t)).await?;
                println!();
                println!("✓ text transfer_id={id}");
            }
            if let Some(p) = file {
                let id = send_with_progress(&client, client.send_file(&peer, p)).await?;
                println!();
                println!("✓ file transfer_id={id}");
            }
            if !no_hold {
                println!("holding link; Ctrl-C to exit");
                tokio::signal::ctrl_c().await?;
                client.disconnect(&peer).await;
            }
        }
        Command::RelaySend {
            room,
            file,
            text,
            store,
            chunk_size,
        } => {
            let client = RelayClient::new(
                RelayBackend::file(store),
                RelayTransferOpts {
                    chunk_size,
                    auth_token: None,
                },
            );
            let room = RoomId::from_code(room);
            if let Some(t) = text {
                let id = client.send_text(room.clone(), t.as_bytes()).await?;
                println!("relay text room={room} id={id}");
            } else if let Some(p) = file {
                let id = client.send_file(room.clone(), p).await?;
                println!("relay file room={room} id={id}");
            } else {
                anyhow::bail!("provide --file or --text");
            }
        }
        Command::RelayRecv {
            room,
            out,
            store,
            text,
        } => {
            let client =
                RelayClient::new(RelayBackend::file(store), RelayTransferOpts::default());
            let room = RoomId::from_code(room);
            if text {
                println!("{}", client.recv_text(&room).await?);
            } else {
                let dest = if out.is_dir() {
                    out.join("relay-download.bin")
                } else {
                    out
                };
                let name = client.recv_to_file(&room, &dest).await?;
                if dest.file_name().and_then(|s| s.to_str()) == Some("relay-download.bin") {
                    let final_path = dest.with_file_name(&name);
                    tokio::fs::rename(&dest, &final_path).await?;
                    println!("saved {} → {}", name, final_path.display());
                } else {
                    println!("saved {} → {}", name, dest.display());
                }
            }
        }
    }
    Ok(())
}


fn print_progress(p: &Progress) {
    let pct = p
        .fraction
        .map(|f| format!("{:.0}%", f * 100.0))
        .unwrap_or_else(|| "?%".into());
    let speed = p
        .bytes_per_sec
        .map(format_bps)
        .unwrap_or_default();
    let eta = p
        .eta_secs
        .map(|e| format!("ETA {e:.0}s"))
        .unwrap_or_default();
    let name = p.name.as_deref().unwrap_or("");
    let dir = match p.direction {
        rsend_core::types::TransferDirection::Send => "↑",
        rsend_core::types::TransferDirection::Receive => "↓",
    };
    if let Some(total) = p.bytes_total {
        eprint!(
            "\r  {dir} {name}  {pct}  {}/{}  {speed}  {eta}   ",
            p.bytes_done, total
        );
    } else {
        eprint!("\r  {dir} {name}  {} B  {speed}   ", p.bytes_done);
    }
    let _ = io::Write::flush(&mut io::stderr());
}

fn format_bps(s: f64) -> String {
    if s >= 1_000_000.0 {
        format!("{:.1} MB/s", s / 1_000_000.0)
    } else if s >= 1000.0 {
        format!("{:.0} KB/s", s / 1000.0)
    } else {
        format!("{s:.0} B/s")
    }
}

async fn send_with_progress<F, T>(client: &RsendClient, fut: F) -> anyhow::Result<T>
where
    F: std::future::Future<Output = anyhow::Result<T>>,
{
    let mut rx = client.subscribe_progress();
    let pump = tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(p) => print_progress(&p),
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(_) => break,
            }
        }
    });
    let result = fut.await;
    pump.abort();
    result
}

fn default_name() -> String {
    hostname::get()
        .ok()
        .and_then(|h| h.into_string().ok())
        .unwrap_or_else(|| "rsend".into())
}

fn make_client(pin: Option<String>, name: Option<String>) -> RsendClient {
    let mut cfg = ClientConfig {
        auth_token: pin,
        ..ClientConfig::default()
    };
    if let Some(name) = name {
        cfg.device_name = name;
    }
    RsendClient::new(cfg)
}

fn parse_peer(s: &str) -> anyhow::Result<Peer> {
    if let Ok(addr) = s.parse::<SocketAddr>() {
        return Ok(Peer::new(addr.ip().to_string(), addr.port()));
    }
    let (host, port) = match s.rsplit_once(':') {
        Some((h, p)) if p.chars().all(|c| c.is_ascii_digit()) => (h.to_string(), p.parse()?),
        _ => (s.to_string(), 51888),
    };
    Ok(Peer::new(host, port))
}
