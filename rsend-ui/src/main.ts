import { invoke } from "@tauri-apps/api/core";
import { listen } from "@tauri-apps/api/event";
import { open } from "@tauri-apps/plugin-dialog";

type UiEvent =
  | { type: "listening"; addr: string }
  | { type: "peer_connected"; peer: string }
  | { type: "peer_disconnected"; peer: string }
  | {
      type: "received";
      name: string;
      kind: string;
      bytes: number;
      path?: string | null;
      text?: string | null;
      bytes_per_sec?: number | null;
      elapsed_secs?: number | null;
    }
  | {
      type: "progress";
      transfer_id: string;
      direction: string;
      phase: string;
      name?: string | null;
      bytes_done: number;
      bytes_total?: number | null;
      bytes_per_sec?: number | null;
      eta_secs?: number | null;
      fraction?: number | null;
      path?: string | null;
    }
  | { type: "error"; message: string }
  | { type: "log"; message: string };

type PeerInfo = {
  name: string;
  host: string;
  port: number;
  addrs: string[];
  target: string;
};

type ScanHit = { addr: string; rtt_ms: number };

const $ = <T extends HTMLElement>(id: string) =>
  document.getElementById(id) as T | null;

function log(msg: string) {
  const el = $("log");
  if (!el) return;
  const line = document.createElement("div");
  line.textContent = `${new Date().toLocaleTimeString()}  ${msg}`;
  el.prepend(line);
}

function setOnline(on: boolean, addr?: string) {
  const badge = $("status");
  const label = $("status-label");
  if (badge) {
    badge.className = `status-pill ${on ? "online" : "offline"}`;
  }
  if (label) label.textContent = on ? "Listening" : "Offline";
  const start = $("btn-start") as HTMLButtonElement | null;
  const stop = $("btn-stop") as HTMLButtonElement | null;
  if (start) start.disabled = on;
  if (stop) stop.disabled = !on;
  const la = $("listen-addr");
  if (la) {
    if (on && addr) {
      la.hidden = false;
      la.textContent = `Listening on ${addr}`;
    } else {
      la.hidden = true;
      la.textContent = "";
    }
  }
}

function pin() {
  const v = ($("pin") as HTMLInputElement)?.value?.trim();
  return v || null;
}
function name() {
  const v = ($("name") as HTMLInputElement)?.value?.trim();
  return v || null;
}
function peer() {
  return ($("peer") as HTMLInputElement)?.value?.trim() || "";
}

function renderPeers(peers: PeerInfo[]) {
  const list = $("peer-list");
  if (!list) return;
  list.innerHTML = "";
  if (!peers.length) {
    list.innerHTML =
      '<li class="peer-empty footnote">No peers found — is the other device listening?</li>';
    return;
  }
  for (const p of peers) {
    const li = document.createElement("li");
    li.innerHTML = `<span class="peer-name">${escapeHtml(p.name)}</span><span class="peer-target">${escapeHtml(p.target)}</span>`;
    li.title = p.addrs.join(", ");
    li.onclick = () => {
      const input = $("peer") as HTMLInputElement;
      if (input) input.value = p.target;
    };
    list.appendChild(li);
  }
}

function escapeHtml(s: string) {
  return s
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

function formatBytes(n: number): string {
  if (!Number.isFinite(n) || n < 0) return "—";
  const u = ["B", "KB", "MB", "GB", "TB"];
  let i = 0;
  let v = n;
  while (v >= 1024 && i < u.length - 1) {
    v /= 1024;
    i++;
  }
  return `${v < 10 && i > 0 ? v.toFixed(1) : Math.round(v)} ${u[i]}`;
}

function formatSpeed(bps?: number | null): string {
  if (bps == null || !Number.isFinite(bps) || bps <= 0) return "";
  return `${formatBytes(bps)}/s`;
}

function formatEta(secs?: number | null): string {
  if (secs == null || !Number.isFinite(secs) || secs < 0) return "";
  if (secs < 1) return "ETA <1s";
  if (secs < 60) return `ETA ${Math.ceil(secs)}s`;
  const m = Math.floor(secs / 60);
  const s = Math.ceil(secs % 60);
  return `ETA ${m}m ${s}s`;
}

const lastLoggedPct = new Map<string, number>();

function updateProgress(p: Extract<UiEvent, { type: "progress" }>) {
  const panel = $("progress-panel");
  if (panel) panel.hidden = false;
  const label = $("prog-label");
  const stats = $("prog-stats");
  const bar = $("prog-bar");
  const pctEl = $("prog-pct");
  const speed = $("prog-speed");
  const eta = $("prog-eta");
  const dir = p.direction === "send" ? "↑ send" : "↓ recv";
  const name = p.name || p.path || p.transfer_id.slice(0, 8);
  if (label) label.textContent = `${dir} · ${name}`;
  const total = p.bytes_total ?? null;
  if (stats) {
    stats.textContent = total
      ? `${formatBytes(p.bytes_done)} / ${formatBytes(total)}`
      : formatBytes(p.bytes_done);
  }
  const frac =
    p.fraction != null
      ? p.fraction
      : total && total > 0
        ? p.bytes_done / total
        : p.phase === "done"
          ? 1
          : 0;
  const percent = Math.round(Math.min(1, Math.max(0, frac)) * 100);
  if (bar) (bar as HTMLElement).style.width = `${percent}%`;
  const track = $("prog-track");
  if (track) track.setAttribute("aria-valuenow", String(percent));
  if (pctEl) pctEl.textContent = `${percent}%`;
  if (speed) speed.textContent = formatSpeed(p.bytes_per_sec);
  if (eta) eta.textContent = p.phase === "done" ? "done" : formatEta(p.eta_secs);

  // Activity: log mid-transfer speed every ~10% (and on done)
  const bucket = Math.floor(percent / 10) * 10;
  const prev = lastLoggedPct.get(p.transfer_id) ?? -1;
  if (p.phase === "done" || (p.phase === "transferring" && bucket >= 10 && bucket > prev)) {
    lastLoggedPct.set(p.transfer_id, bucket);
    const spd = formatSpeed(p.bytes_per_sec);
    const tot = p.bytes_total != null ? formatBytes(p.bytes_total) : "?";
    const dir = p.direction === "send" ? "↑" : "↓";
    log(
      `${dir} ${p.name || "transfer"} ${percent}% ${formatBytes(p.bytes_done)}/${tot}` +
        (spd ? `  ${spd}` : "") +
        (p.eta_secs != null && p.phase !== "done" ? `  ${formatEta(p.eta_secs)}` : ""),
    );
  }
  if (p.phase === "done") lastLoggedPct.delete(p.transfer_id);
}

async function start() {
  try {
    const addr = await invoke<string>("start_listening", {
      bind: ($("bind") as HTMLInputElement).value,
      dir: ($("dir") as HTMLInputElement).value,
      name: name(),
      pin: pin(),
      mdns: ($("mdns") as HTMLInputElement).checked,
    });
    setOnline(true, addr);
    log(`started on ${addr}`);
  } catch (e) {
    log(`start failed: ${e}`);
  }
}

async function stop() {
  try {
    await invoke("stop_listening");
    setOnline(false);
    log("stopped");
  } catch (e) {
    log(`stop failed: ${e}`);
  }
}

async function browsePeers() {
  log("browsing mDNS…");
  try {
    const peers = await invoke<PeerInfo[]>("list_peers", { seconds: 3 });
    renderPeers(peers);
    log(`found ${peers.length} peer(s)`);
  } catch (e) {
    log(`peers failed: ${e}`);
  }
}

async function scan() {
  const range = ($("scan-range") as HTMLInputElement).value.trim();
  if (!range) {
    log("enter a range like 192.168.1.0/24");
    return;
  }
  log(`scanning ${range}…`);
  try {
    const hits = await invoke<ScanHit[]>("scan_range", { range, port: 51888 });
    const asPeers: PeerInfo[] = hits.map((h) => ({
      name: "tcp",
      host: h.addr,
      port: 51888,
      addrs: [h.addr],
      target: h.addr.includes(":") ? h.addr : `${h.addr}:51888`,
    }));
    // fix target if already has port
    for (const p of asPeers) {
      if (!p.target.includes(":")) p.target = `${p.host}:51888`;
      // ScanHit.addr is SocketAddr string already host:port
      p.target = hits.find((h) => h.addr === p.host || h.addr.startsWith(p.host))?.addr || p.target;
    }
    const list = hits.map((h) => ({
      name: `rtt ${h.rtt_ms}ms`,
      host: h.addr,
      port: 51888,
      addrs: [h.addr],
      target: h.addr,
    }));
    renderPeers(list);
    log(`scan: ${hits.length} open`);
  } catch (e) {
    log(`scan failed: ${e}`);
  }
}

async function sendText() {
  const t = ($("text") as HTMLInputElement).value;
  const p = peer();
  if (!p || !t) {
    log("need peer + text");
    return;
  }
  try {
    const id = await invoke<string>("send_text", {
      peer: p,
      text: t,
      pin: pin(),
      name: name(),
    });
    const sr = $("send-result"); if (sr) { sr.hidden = false; sr.textContent = `Sent message · ${id}`; }
    log(`text → ${p} (${id})`);
  } catch (e) {
    log(`send text failed: ${e}`);
  }
}

async function sendFile() {
  const p = peer();
  if (!p) {
    log("need peer");
    return;
  }
  const selected = await open({ multiple: false, directory: false });
  if (!selected || Array.isArray(selected)) return;
  try {
    const id = await invoke<string>("send_file", {
      peer: p,
      path: selected,
      pin: pin(),
      name: name(),
    });
    const sr = $("send-result"); if (sr) { sr.hidden = false; sr.textContent = `Sent file · ${id}`; }
    log(`file → ${p} (${id})`);
  } catch (e) {
    log(`send file failed: ${e}`);
  }
}

async function sendFolder() {
  const p = peer();
  if (!p) {
    log("need peer");
    return;
  }
  const selected = await open({ multiple: false, directory: true });
  if (!selected || Array.isArray(selected)) return;
  try {
    const id = await invoke<string>("send_folder", {
      peer: p,
      path: selected,
      pin: pin(),
      name: name(),
    });
    const sr = $("send-result"); if (sr) { sr.hidden = false; sr.textContent = `Sent folder · ${id}`; }
    log(`folder → ${p} (${id})`);
  } catch (e) {
    log(`send folder failed: ${e}`);
  }
}

window.addEventListener("DOMContentLoaded", async () => {
  try {
    const n = await invoke<string>("cmd_default_device_name");
    const input = $("name") as HTMLInputElement;
    if (input && !input.value) input.value = n;
  } catch {
    /* not in tauri */
  }

  try {
    const d = await invoke<string>("default_download_dir");
    const input = $("dir") as HTMLInputElement;
    if (input && (!input.value || input.value === ".")) input.value = d;
  } catch {
    /* not in tauri */
  }

  $("btn-open-dir")?.addEventListener("click", async () => {
    const dir = ($("dir") as HTMLInputElement)?.value ?? "";
    try {
      await invoke("open_save_dir", { dir });
    } catch (e) {
      log(`open folder failed: ${e}`);
    }
  });

  $("btn-rand-name")?.addEventListener("click", async () => {
    try {
      const n = await invoke<string>("random_name");
      const input = $("name") as HTMLInputElement;
      if (input) input.value = n;
    } catch (e) {
      log(`random name failed: ${e}`);
    }
  });

  try {
    const on = await invoke<boolean>("is_listening");
    setOnline(on);
  } catch {
    setOnline(false);
  }

  $("btn-start")?.addEventListener("click", () => void start());
  $("btn-stop")?.addEventListener("click", () => void stop());
  $("btn-peers")?.addEventListener("click", () => void browsePeers());
  $("btn-scan")?.addEventListener("click", () => void scan());
  $("btn-text")?.addEventListener("click", () => void sendText());
  $("btn-file")?.addEventListener("click", () => void sendFile());
  $("btn-folder")?.addEventListener("click", () => void sendFolder());

  await listen<UiEvent>("rsend://event", (e) => {
    const p = e.payload;
    switch (p.type) {
      case "listening":
        setOnline(true, p.addr);
        log(`listening ${p.addr}`);
        break;
      case "peer_connected":
        log(`← connected ${p.peer}`);
        break;
      case "peer_disconnected":
        log(`← closed ${p.peer}`);
        break;
      case "received": {
        const spd = formatSpeed(p.bytes_per_sec);
        const elapsed =
          p.elapsed_secs != null ? `${p.elapsed_secs.toFixed(2)}s` : "";
        const bits = [
          `✓ received ${p.name} (${p.kind})`,
          formatBytes(p.bytes),
          spd,
          elapsed,
          p.path ?? "",
          p.text ?? "",
        ].filter(Boolean);
        log(bits.join("  "));
        break;
      }
      case "progress":
        updateProgress(p);
        break;
      case "error":
        log(`error: ${p.message}`);
        break;
      case "log":
        log(p.message);
        break;
    }
  });
});
