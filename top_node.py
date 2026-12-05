#!/usr/bin/env python3
# Top-Layer Raspberry Pi Central Coordinator (TOP)
# - Receives 15s heartbeats and state packets from Middle Pis (MID-01, MID-02, MID-03)
# - Tracks Middle Pi Online/Offline status (45s heartbeat timeout) and displays on dashboard
# - Aggregates room contexts, BLE proximity RSSI, and participant assignments (MOD-01..MOD-08)
# - Broadcasts synchronized capture triggers and resets across all Middle Pis

from __future__ import annotations

import csv
import json
import os
import shutil
import socket
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

# --- CONFIGURATION ---
TOP_ID = os.getenv("TOP_ID") or socket.gethostname().upper()
LISTEN_PORT = int(os.getenv("TOP_PORT", "8000"))
MIDDLE_CONTROL_PORT = int(os.getenv("MIDDLE_PORT", "8001"))
BOTTOM_CONTROL_PORT = int(os.getenv("SIM_CONTROL_PORT", "8002"))

EXPECTED_MIDDLE_IDS = [
    m.strip().upper()
    for m in os.getenv("EXPECTED_MIDDLE_IDS", "MID-01,MID-02,MID-03").split(",")
    if m.strip()
]
EXPECTED_MODULE_IDS = [
    m.strip().upper()
    for m in os.getenv(
        "EXPECTED_MODULE_IDS",
        "MOD-01,MOD-02,MOD-03,MOD-04,MOD-05,MOD-06,MOD-07,MOD-08",
    ).split(",")
    if m.strip()
]

MIDDLE_OFFLINE_TIMEOUT_S = float(os.getenv("MIDDLE_OFFLINE_TIMEOUT_S", "45.0"))
PARTICIPANT_OFFLINE_TIMEOUT_S = float(os.getenv("PARTICIPANT_OFFLINE_TIMEOUT_S", "50.0"))
BLE_STALE_S = float(os.getenv("BLE_STALE_S", "20.0"))

OUT_DIR = Path("data")
ASSIGNMENTS_FILE = Path("room_assignments.json")

TOP_CSV_HEADER = [
    "received_at",
    "top_id",
    "middle_id",
    "event",
    "trigger_module",
    "rm_temp_c",
    "active_bottom_count",
    "mean_eda_peaks_2min",
    "mean_bpm",
    "mean_resp_rate_min",
    "mean_temp_c",
    "device_setting",
    "music",
    "color",
    "aroma",
    "ac_target_temp_c",
    "conflict_detected",
    "conflict_outlier",
]

# --- GLOBAL STATE ---
START_MONO = time.monotonic()
state_lock = threading.Lock()

middle_records: dict[str, dict] = {}
middle_last_seen_mono: dict[str, float] = {}
middle_last_seen_iso: dict[str, str] = {}

participant_records: dict[str, dict] = {}
participant_last_seen_mono: dict[str, float] = {}

# ble_rssi[mod_id][mid_id] = {"rssi": int, "ts_mono": float}
ble_rssi: dict[str, dict[str, dict]] = {}

# room_assignments[mod_id] = "MID-01" | "MID-02" | "MID-03" | ""
room_assignments: dict[str, str] = {}
capture_command_seq = 0
last_capture_info: dict | None = None


def _load_assignments() -> dict[str, str]:
    if not ASSIGNMENTS_FILE.exists():
        return {}
    try:
        raw = json.loads(ASSIGNMENTS_FILE.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            return {
                str(k).strip().upper(): str(v).strip().upper()
                for k, v in raw.items()
                if str(k).strip()
            }
    except Exception:
        pass
    return {}


def _save_assignments_locked() -> None:
    try:
        ASSIGNMENTS_FILE.write_text(
            json.dumps(room_assignments, indent=2, sort_keys=True),
            encoding="utf-8",
        )
    except OSError:
        pass


room_assignments = _load_assignments()


def post_json(url: str, payload: dict, timeout: float = 3.5) -> tuple[bool, dict]:
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="ignore")
            parsed = json.loads(raw) if raw.strip() else {}
            return (200 <= resp.status < 300), (parsed if isinstance(parsed, dict) else {})
    except (urllib.error.URLError, TimeoutError, OSError, ValueError):
        return False, {}


def _build_middle_snapshot_locked() -> dict[str, dict]:
    now_mono = time.monotonic()
    all_mids = sorted(
        set(EXPECTED_MIDDLE_IDS)
        | set(middle_records.keys())
        | set(middle_last_seen_mono.keys())
    )
    out: dict[str, dict] = {}
    for mid in all_mids:
        base = dict(middle_records.get(mid, {}))
        last_mono = middle_last_seen_mono.get(mid)
        if last_mono is None:
            age_s = None
            is_online = False
        else:
            age_s = round(max(0.0, now_mono - last_mono), 1)
            is_online = age_s <= MIDDLE_OFFLINE_TIMEOUT_S

        base["middle_id"] = mid
        base["online"] = is_online
        base["status"] = "Online" if is_online else "Offline"
        base["last_seen_ago_s"] = age_s
        base["last_seen_at"] = middle_last_seen_iso.get(mid)
        if not is_online:
            base["recording_module_ids"] = []
        out[mid] = base
    return out


def _build_participant_snapshot_locked(middles_snap: dict[str, dict]) -> dict[str, dict]:
    now_mono = time.monotonic()
    all_mods = sorted(
        set(EXPECTED_MODULE_IDS)
        | set(participant_records.keys())
        | set(room_assignments.keys())
        | set(ble_rssi.keys())
    )

    # Map which online Middle Pi currently reports each Bottom Pi attached
    attached_mid_by_mod: dict[str, str] = {}
    for mid, m_info in middles_snap.items():
        if not m_info.get("online"):
            continue
        b_nodes = m_info.get("bottom_nodes") or {}
        for mod_id, b_info in b_nodes.items():
            attached_mid_by_mod[mod_id] = mid
            rec = participant_records.setdefault(mod_id, {"module_id": mod_id})
            if isinstance(b_info, dict):
                if b_info.get("ip"):
                    rec["ip"] = b_info["ip"]
                rec["is_recording"] = bool(b_info.get("is_recording", False))
                rec["recording_elapsed_s"] = float(b_info.get("recording_elapsed_s", 0.0))
                rec["sim_mode"] = bool(b_info.get("sim_mode", False))
                if b_info.get("latest_reading") is not None:
                    rec["latest_reading"] = b_info["latest_reading"]
            # Refresh last_seen based on Middle Pi's report
            m_age = float(m_info.get("last_seen_ago_s") or 0.0)
            b_age = float((b_info or {}).get("last_seen_ago_s") or 0.0)
            participant_last_seen_mono[mod_id] = now_mono - (m_age + b_age)

    out: dict[str, dict] = {}
    for mod_id in all_mods:
        rec = dict(participant_records.get(mod_id, {"module_id": mod_id}))
        last_mono = participant_last_seen_mono.get(mod_id)
        if last_mono is None:
            age_s = None
            is_online = False
        else:
            age_s = round(max(0.0, now_mono - last_mono), 1)
            is_online = age_s <= PARTICIPANT_OFFLINE_TIMEOUT_S

        # Fresh BLE RSSI readings per room
        fresh_rssi: dict[str, int] = {}
        for mid_id, r_info in (ble_rssi.get(mod_id) or {}).items():
            if (now_mono - r_info["ts_mono"]) <= BLE_STALE_S:
                fresh_rssi[mid_id] = int(r_info["rssi"])

        nearest_mid = max(fresh_rssi, key=lambda k: fresh_rssi[k]) if fresh_rssi else None
        assigned_mid = room_assignments.get(mod_id, "")
        active_mid = attached_mid_by_mod.get(mod_id, assigned_mid)

        rec["module_id"] = mod_id
        rec["online"] = is_online
        rec["status"] = "Online" if is_online else "Offline"
        rec["last_seen_ago_s"] = age_s
        rec["assigned_middle"] = assigned_mid
        rec["attached_middle"] = attached_mid_by_mod.get(mod_id, "")
        rec["effective_middle"] = active_mid
        rec["ble_rssi"] = fresh_rssi
        rec["nearest_middle_ble"] = nearest_mid
        if not is_online:
            rec["is_recording"] = False
        out[mod_id] = rec
    return out


def build_state_payload_locked() -> dict:
    middles_snap = _build_middle_snapshot_locked()
    participants_snap = _build_participant_snapshot_locked(middles_snap)
    middle_urls = {
        mid: f"http://{info['ip']}:{info.get('listen_port', MIDDLE_CONTROL_PORT)}"
        for mid, info in middles_snap.items()
        if info.get("ip")
    }
    return {
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "top_id": TOP_ID,
        "uptime_s": round(time.monotonic() - START_MONO, 1),
        "middle_offline_timeout_s": MIDDLE_OFFLINE_TIMEOUT_S,
        "middle_nodes": middles_snap,
        "participants": participants_snap,
        "assignments": dict(room_assignments),
        "middle_urls": middle_urls,
        "last_capture": last_capture_info,
    }


def append_top_csv(packet: dict) -> None:
    OUT_DIR.mkdir(exist_ok=True)
    csv_path = OUT_DIR / f"{TOP_ID}_received.csv"
    write_header = not csv_path.exists()
    gs = packet.get("group_summary") or {}
    ctx = packet.get("context_analysis") or {}
    ctrl = ctx.get("room_control") or {}
    try:
        with open(csv_path, "a", newline="", encoding="utf-8") as cf:
            cw = csv.writer(cf)
            if write_header:
                cw.writerow(TOP_CSV_HEADER)
            cw.writerow([
                datetime.now().isoformat(timespec="seconds"),
                TOP_ID,
                packet.get("middle_id", ""),
                packet.get("event", ""),
                packet.get("trigger_module") or "",
                packet.get("rm_temp_c", ""),
                packet.get("active_bottom_count", ""),
                gs.get("mean_eda_peaks_2min", ""),
                gs.get("mean_bpm", ""),
                gs.get("mean_resp_rate_min", ""),
                gs.get("mean_temp_c", ""),
                ctrl.get("device_setting", ""),
                ctrl.get("music", ""),
                ctrl.get("color", ""),
                ctrl.get("aroma", ""),
                ctrl.get("ac_target_temp_c", ""),
                ctx.get("conflict_detected", ""),
                ctx.get("conflict_outlier") or "",
            ])
    except OSError:
        pass


def trigger_all_captures(source: str = "top_dashboard", target_middle: str = "") -> dict:
    global capture_command_seq, last_capture_info
    with state_lock:
        capture_command_seq += 1
        cmd_id = capture_command_seq
        middles_snap = _build_middle_snapshot_locked()
        targets: dict[str, tuple[str, int]] = {}
        for mid, info in middles_snap.items():
            if target_middle and mid != target_middle:
                continue
            if info.get("ip") and info.get("online"):
                targets[mid] = (str(info["ip"]), int(info.get("listen_port", MIDDLE_CONTROL_PORT)))

    cmd_payload = {
        "command_id": cmd_id,
        "top_id": TOP_ID,
        "source": source,
        "issued_at": datetime.now().isoformat(timespec="seconds"),
    }

    results: dict[str, dict] = {}
    res_lock = threading.Lock()

    def _call_mid(mid: str, ip: str, port: int):
        ok, resp = post_json(f"http://{ip}:{port}/api/trigger_capture", cmd_payload, timeout=4.5)
        with res_lock:
            results[mid] = resp if ok else {"ok": False, "error": "unreachable"}

    threads = [
        threading.Thread(target=_call_mid, args=(mid, ip, port), daemon=True)
        for mid, (ip, port) in targets.items()
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5.0)

    summary = {
        "ok": True,
        "command_id": cmd_id,
        "issued_at": cmd_payload["issued_at"],
        "results": results,
    }
    with state_lock:
        last_capture_info = summary
    print(f"[{TOP_ID}] Broadcast Capture #{cmd_id} -> {results}")
    return summary


def reset_entire_cluster() -> dict:
    global last_capture_info
    with state_lock:
        middles_snap = _build_middle_snapshot_locked()
        targets = {
            mid: (str(info["ip"]), int(info.get("listen_port", MIDDLE_CONTROL_PORT)))
            for mid, info in middles_snap.items()
            if info.get("ip")
        }
        for info in middle_records.values():
            info["bottom_nodes"] = {}
            info["active_bottom_count"] = 0
            info["recording_module_ids"] = []
        for p_info in participant_records.values():
            p_info["latest_reading"] = None
            p_info["is_recording"] = False
            p_info["recording_elapsed_s"] = 0.0
        last_capture_info = None

    if OUT_DIR.exists():
        for item in OUT_DIR.iterdir():
            try:
                if item.is_dir():
                    shutil.rmtree(item)
                else:
                    item.unlink()
            except OSError:
                pass
    OUT_DIR.mkdir(exist_ok=True)

    reset_results: dict[str, bool] = {}
    for mid, (ip, port) in sorted(targets.items()):
        ok, _ = post_json(f"http://{ip}:{port}/api/reset", {}, timeout=3.0)
        reset_results[mid] = ok

    print(f"[{TOP_ID}] Cluster reset executed -> {reset_results}")
    return {"ok": True, "top_id": TOP_ID, "middle_reset": reset_results}


def assign_participant_room(mod_id: str, target_mid: str) -> dict:
    mod_id = mod_id.strip().upper()
    target_mid = target_mid.strip().upper()
    with state_lock:
        prev_mid = room_assignments.get(mod_id, "")
        if target_mid in ("", "NONE", "UNASSIGNED"):
            room_assignments.pop(mod_id, None)
            target_mid = ""
        else:
            room_assignments[mod_id] = target_mid
        _save_assignments_locked()

        middles_snap = _build_middle_snapshot_locked()
        prev_info = middles_snap.get(prev_mid) if prev_mid else None
        new_info = middles_snap.get(target_mid) if target_mid else None
        p_info = participant_records.get(mod_id, {})
        b_ip = p_info.get("ip", "")
        new_mid_url = (
            f"http://{new_info['ip']}:{new_info.get('listen_port', MIDDLE_CONTROL_PORT)}"
            if (new_info and new_info.get("ip"))
            else ""
        )

    # Notify previous Middle Pi to detach immediately if switching rooms
    if prev_mid and prev_mid != target_mid and prev_info and prev_info.get("ip"):
        post_json(
            f"http://{prev_info['ip']}:{prev_info.get('listen_port', MIDDLE_CONTROL_PORT)}/api/detach",
            {"module_id": mod_id},
            timeout=2.0,
        )

    # Notify Bottom Pi directly if its IP is known
    if b_ip:
        post_json(
            f"http://{b_ip}:{BOTTOM_CONTROL_PORT}/api/assign",
            {"module_id": mod_id, "middle_id": target_mid, "middle_url": new_mid_url},
            timeout=2.0,
        )

    print(f"[{TOP_ID}] Assigned {mod_id} -> {target_mid or 'UNASSIGNED'}")
    return {
        "ok": True,
        "module_id": mod_id,
        "middle_id": target_mid,
        "middle_url": new_mid_url,
    }


TOP_DASHBOARD_HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Top Pi — Vital-Sign & Room Control Cluster</title>
<style>
  * { box-sizing: border-box; }
  body { background:#0b1120; color:#e2e8f0; font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif; margin:0; padding:20px; }
  .header { display:flex; flex-wrap:wrap; justify-content:space-between; align-items:center; gap:12px; margin-bottom:18px; }
  h1 { font-size:22px; margin:0; }
  .sub { font-size:12px; color:#94a3b8; margin-top:4px; }
  .actions { display:flex; gap:10px; flex-wrap:wrap; }
  button { border:none; border-radius:8px; padding:10px 16px; font-size:13px; font-weight:600; cursor:pointer; }
  .btn-primary { background:#2563eb; color:#fff; }
  .btn-primary:hover { background:#1d4ed8; }
  .btn-danger { background:#991b1b; color:#fee2e2; }
  .btn-danger:hover { background:#7f1d1d; }
  .section-title { font-size:13px; font-weight:700; text-transform:uppercase; letter-spacing:0.06em; color:#94a3b8; margin:18px 0 10px 0; display:flex; justify-content:space-between; }
  .mid-grid { display:grid; grid-template-columns:repeat(auto-fit, minmax(300px, 1fr)); gap:14px; }
  .card { background:#111827; border:1px solid #1f2937; border-radius:12px; padding:16px; }
  .card.online { border-color:#166534; }
  .card.offline { border-color:#991b1b; background:#181116; }
  .card-top { display:flex; justify-content:space-between; align-items:center; margin-bottom:10px; }
  .mid-name { font-size:18px; font-weight:700; color:#f8fafc; }
  .badge { font-size:11px; font-weight:700; padding:3px 9px; border-radius:999px; display:inline-flex; align-items:center; gap:6px; }
  .badge.on { background:rgba(22,163,74,0.2); color:#4ade80; border:1px solid #166534; }
  .badge.off { background:rgba(220,38,38,0.2); color:#f87171; border:1px solid #991b1b; }
  .dot { width:8px; height:8px; border-radius:50%; display:inline-block; }
  .dot.on { background:#22c55e; }
  .dot.off { background:#ef4444; }
  .kv { display:grid; grid-template-columns:125px 1fr; row-gap:5px; font-size:13px; margin-top:8px; }
  .k { color:#94a3b8; }
  .v { color:#f1f5f9; font-weight:500; }
  .swatch { width:12px; height:12px; border-radius:3px; display:inline-block; vertical-align:middle; margin-right:6px; border:1px solid #475569; }
  .alert { margin-top:10px; padding:6px 10px; border-radius:6px; font-size:12px; background:rgba(234,179,8,0.16); border:1px solid #a16207; color:#fde047; }
  table { width:100%; border-collapse:collapse; background:#111827; border-radius:12px; overflow:hidden; border:1px solid #1f2937; font-size:13px; }
  th, td { padding:10px 12px; text-align:left; border-bottom:1px solid #1f2937; }
  th { background:#0f172a; color:#94a3b8; font-size:11px; text-transform:uppercase; letter-spacing:0.05em; }
  select { background:#1e293b; color:#f8fafc; border:1px solid #334155; border-radius:6px; padding:5px 8px; font-size:12px; }
  .toast { position:fixed; bottom:18px; right:18px; background:#1e293b; border:1px solid #334155; color:#f8fafc; padding:10px 14px; border-radius:8px; font-size:13px; display:none; }
</style>
</head>
<body>
  <div class="header">
    <div>
      <h1 id="top-title">Top Pi — Cluster Control & Monitoring</h1>
      <div class="sub" id="top-sub">Loading cluster state...</div>
    </div>
    <div class="actions">
      <button class="btn-primary" onclick="triggerCapture()">Trigger Capture Now (All Rooms)</button>
      <button class="btn-danger" onclick="resetCluster()">Initialize (Clear All Data)</button>
    </div>
  </div>

  <div class="section-title">
    <span>Middle Nodes (Room Controllers — 45s Heartbeat Timeout)</span>
    <span id="mid-summary">-</span>
  </div>
  <div class="mid-grid" id="mid-grid"></div>

  <div class="section-title">
    <span>Participant Nodes (Bottom Pis)</span>
    <span id="mod-summary">-</span>
  </div>
  <table>
    <thead>
      <tr>
        <th>Module</th>
        <th>Status</th>
        <th>Assigned Room</th>
        <th>BLE Proximity</th>
        <th>Recording</th>
        <th>EDA (2m)</th>
        <th>BPM</th>
        <th>Resp/min</th>
        <th>Body °C</th>
        <th>Adaptability</th>
      </tr>
    </thead>
    <tbody id="mod-tbody"></tbody>
  </table>

  <div class="toast" id="toast"></div>

<script>
function showToast(msg) {
  const el = document.getElementById('toast');
  el.textContent = msg;
  el.style.display = 'block';
  setTimeout(() => { el.style.display = 'none'; }, 3500);
}

async function triggerCapture() {
  const res = await fetch('/api/trigger_capture', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ source: 'top_dashboard' })
  });
  const d = await res.json();
  showToast(`Capture Command #${d.command_id} sent to online Middle Pis.`);
  refresh();
}

async function resetCluster() {
  if (!confirm('Clear all recorded data and reset all rooms to Standby?')) return;
  await fetch('/api/reset', { method: 'POST' });
  showToast('Cluster reset complete.');
  refresh();
}

async function assignRoom(modId, midId) {
  await fetch('/api/assign', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ module_id: modId, middle_id: midId })
  });
  showToast(`${modId} assigned to ${midId || 'Unassigned'}.`);
  refresh();
}

async function refresh() {
  try {
    const res = await fetch('/api/state');
    const d = await res.json();
    document.getElementById('top-title').textContent = `${d.top_id} — Cluster Control & Monitoring`;
    const lastCap = d.last_capture ? ` | Last Capture #${d.last_capture.command_id} @ ${d.last_capture.issued_at}` : '';
    document.getElementById('top-sub').textContent = `Updated: ${d.timestamp} | Uptime: ${Math.floor(d.uptime_s)}s${lastCap}`;

    const mids = d.middle_nodes || {};
    const midKeys = Object.keys(mids).sort();
    let midOnline = 0;

    document.getElementById('mid-grid').innerHTML = midKeys.map(k => {
      const m = mids[k] || {};
      const on = Boolean(m.online);
      if (on) midOnline++;
      const ctx = m.context_analysis || {};
      const ctrl = ctx.room_control || {};
      const seenTxt = (m.last_seen_ago_s !== null && m.last_seen_ago_s !== undefined)
        ? `${m.last_seen_ago_s}s ago`
        : 'Never connected';
      const tempTxt = (m.rm_temp_c !== undefined && m.rm_temp_c !== null)
        ? `${m.rm_temp_c}°C (${m.rm_temp_source || 'default'}) → AC ${ctrl.ac_target_temp_c ?? 22}°C`
        : '-';
      const modsTxt = (m.active_module_ids && m.active_module_ids.length)
        ? m.active_module_ids.join(', ')
        : 'None';
      const cdTxt = ctrl.cooldown_remaining_s > 0
        ? ` (Cooldown: ${Math.ceil(ctrl.cooldown_remaining_s)}s${ctrl.pending_setting ? ', queued: ' + ctrl.pending_setting : ''})`
        : '';
      const conflictHtml = ctx.conflict_detected
        ? `<div class="alert">Conflict detected — Outlier: <strong>${ctx.conflict_outlier}</strong></div>`
        : '';

      return `<div class="card ${on ? 'online' : 'offline'}">
        <div class="card-top">
          <span class="mid-name">${k}</span>
          <span class="badge ${on ? 'on' : 'off'}"><span class="dot ${on ? 'on' : 'off'}"></span>${on ? 'ONLINE' : 'OFFLINE'}</span>
        </div>
        <div class="kv">
          <div class="k">Heartbeat:</div><div class="v">${seenTxt}${m.ip ? ' (' + m.ip + ')' : ''}</div>
          <div class="k">Room Temp:</div><div class="v">${tempTxt}</div>
          <div class="k">Emotion Mode:</div><div class="v">${ctrl.device_setting || 'Standby'}${cdTxt}</div>
          <div class="k">Music Loop:</div><div class="v">${ctrl.music || 'None (Standby)'}</div>
          <div class="k">Light / Aroma:</div><div class="v"><span class="swatch" style="background:${ctrl.color_hex || '#1e293b'}"></span>${ctrl.color || 'Off'} / ${ctrl.aroma || 'Off'}</div>
          <div class="k">Participants:</div><div class="v">${modsTxt}</div>
        </div>
        ${conflictHtml}
      </div>`;
    }).join('');
    document.getElementById('mid-summary').textContent = `${midOnline} / ${midKeys.length} Online`;

    const parts = d.participants || {};
    const modKeys = Object.keys(parts).sort();
    let modOnline = 0;

    document.getElementById('mod-tbody').innerHTML = modKeys.map(k => {
      const p = parts[k] || {};
      const on = Boolean(p.online);
      if (on) modOnline++;
      const r = p.latest_reading || {};
      const curRoom = p.assigned_middle || p.attached_middle || '';
      const bleEntries = Object.entries(p.ble_rssi || {}).map(([m, v]) => `${m}:${v}`).join(' ');
      const bleTxt = bleEntries ? `${bleEntries}${p.nearest_middle_ble ? ' (Near: ' + p.nearest_middle_ble + ')' : ''}` : '-';
      const recTxt = p.is_recording ? `REC (${Math.round(p.recording_elapsed_s || 0)}s)` : 'Idle';

      const opts = [''].concat(midKeys).map(opt => {
        const label = opt || 'Unassigned';
        const sel = (opt === curRoom) ? 'selected' : '';
        return `<option value="${opt}" ${sel}>${label}</option>`;
      }).join('');

      return `<tr>
        <td><strong>${k}</strong></td>
        <td><span class="badge ${on ? 'on' : 'off'}"><span class="dot ${on ? 'on' : 'off'}"></span>${on ? 'ONLINE' : 'OFFLINE'}</span></td>
        <td><select onchange="assignRoom('${k}', this.value)">${opts}</select></td>
        <td>${bleTxt}</td>
        <td>${recTxt}</td>
        <td>${r.eda_peaks_2min ?? '-'}</td>
        <td>${r.mean_bpm ?? '-'}</td>
        <td>${r.resp_rate_min ?? '-'}</td>
        <td>${r.mean_temp_c ?? '-'}</td>
        <td>${r.adaptability_score !== undefined ? Number(r.adaptability_score).toFixed(3) : '-'}</td>
      </tr>`;
    }).join('');
    document.getElementById('mod-summary').textContent = `${modOnline} / ${modKeys.length} Online`;
  } catch (e) {}
}

refresh();
setInterval(refresh, 2500);
</script>
</body>
</html>
"""


class TopHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args):
        return

    def _send_json(self, code: int, body: dict):
        raw = json.dumps(body).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _send_html(self, html: str):
        raw = html.encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def do_GET(self):
        parsed = urllib.parse.urlsplit(self.path)
        route = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        if route in ("/", "/rooms"):
            self._send_html(TOP_DASHBOARD_HTML)
        elif route == "/api/state":
            with state_lock:
                payload = build_state_payload_locked()
            self._send_json(200, payload)
        elif route == "/api/assignment":
            mod_id = (qs.get("module_id", [""])[0]).strip().upper()
            with state_lock:
                payload = build_state_payload_locked()
            if mod_id:
                assigned = payload["assignments"].get(mod_id, "")
                self._send_json(
                    200,
                    {
                        "module_id": mod_id,
                        "middle_id": assigned,
                        "middle_url": payload["middle_urls"].get(assigned, ""),
                    },
                )
            else:
                self._send_json(
                    200,
                    {
                        "assignments": payload["assignments"],
                        "middle_urls": payload["middle_urls"],
                    },
                )
        else:
            self._send_json(404, {"error": "Not found"})

    def do_POST(self):
        route = urllib.parse.urlsplit(self.path).path
        length = int(self.headers.get("Content-Length", "0"))
        try:
            data = json.loads(self.rfile.read(length).decode("utf-8")) if length > 0 else {}
        except json.JSONDecodeError:
            self._send_json(400, {"error": "Invalid JSON"})
            return

        client_ip = self.client_address[0]
        now_mono = time.monotonic()

        if route == "/api/middle":
            mid = str(data.get("middle_id", "")).strip().upper()
            if not mid:
                self._send_json(400, {"error": "Missing middle_id"})
                return

            packet = dict(data)
            packet["ip"] = client_ip

            with state_lock:
                was_offline = (
                    mid not in middle_last_seen_mono
                    or (now_mono - middle_last_seen_mono[mid]) > MIDDLE_OFFLINE_TIMEOUT_S
                )
                middle_records[mid] = packet
                middle_last_seen_mono[mid] = now_mono
                middle_last_seen_iso[mid] = datetime.now().isoformat(timespec="seconds")

            if was_offline:
                print(f"[{TOP_ID}] Middle node ONLINE: {mid} ({client_ip})")

            event = str(packet.get("event", ""))
            if event in ("reading", "detach", "reset"):
                append_top_csv(packet)

            self._send_json(200, {"ok": True, "top_id": TOP_ID})

        elif route in ("/api/heartbeat", "/api/register"):
            mod_id = str(data.get("module_id", "")).strip().upper()
            if not mod_id:
                self._send_json(400, {"error": "Missing module_id"})
                return

            with state_lock:
                rec = participant_records.setdefault(mod_id, {"module_id": mod_id})
                rec["ip"] = client_ip
                if "is_recording" in data:
                    rec["is_recording"] = bool(data["is_recording"])
                if "recording_elapsed_s" in data:
                    rec["recording_elapsed_s"] = float(data["recording_elapsed_s"])
                if isinstance(data.get("latest_reading"), dict):
                    rec["latest_reading"] = data["latest_reading"]
                participant_last_seen_mono[mod_id] = now_mono

                assigned = room_assignments.get(mod_id, "")
                m_info = middle_records.get(assigned) if assigned else None
                mid_url = (
                    f"http://{m_info['ip']}:{m_info.get('listen_port', MIDDLE_CONTROL_PORT)}"
                    if (m_info and m_info.get("ip"))
                    else ""
                )

            self._send_json(
                200,
                {
                    "ok": True,
                    "top_id": TOP_ID,
                    "module_id": mod_id,
                    "middle_id": assigned,
                    "middle_url": mid_url,
                },
            )

        elif route == "/api/ble_scan":
            mid = str(data.get("middle_id", "")).strip().upper()
            readings = data.get("readings")
            if not mid or not isinstance(readings, dict):
                self._send_json(400, {"error": "Invalid ble_scan payload"})
                return

            with state_lock:
                middle_last_seen_mono[mid] = now_mono
                middle_last_seen_iso[mid] = datetime.now().isoformat(timespec="seconds")
                if mid not in middle_records:
                    middle_records[mid] = {"middle_id": mid, "ip": client_ip}
                for mod_raw, rssi_val in readings.items():
                    mod_id = str(mod_raw).strip().upper()
                    if mod_id.startswith("MOD-"):
                        try:
                            ble_rssi.setdefault(mod_id, {})[mid] = {
                                "rssi": int(rssi_val),
                                "ts_mono": now_mono,
                            }
                        except (TypeError, ValueError):
                            pass

            self._send_json(200, {"ok": True})

        elif route == "/api/assign":
            mod_id = str(data.get("module_id", "")).strip().upper()
            target_mid = str(data.get("middle_id", "")).strip().upper()
            if not mod_id:
                self._send_json(400, {"error": "Missing module_id"})
                return
            res = assign_participant_room(mod_id, target_mid)
            self._send_json(200, res)

        elif route == "/api/trigger_capture":
            target_mid = str(data.get("middle_id", "")).strip().upper()
            source = str(data.get("source", "top_dashboard"))
            res = trigger_all_captures(source=source, target_middle=target_mid)
            self._send_json(200, res)

        elif route == "/api/reset":
            res = reset_entire_cluster()
            self._send_json(200, res)

        else:
            self._send_json(404, {"error": "Not found"})


def main():
    OUT_DIR.mkdir(exist_ok=True)
    server = ThreadingHTTPServer(("0.0.0.0", LISTEN_PORT), TopHandler)
    print(
        f"[{TOP_ID}] Listening on 0.0.0.0:{LISTEN_PORT} "
        f"(Expected Middle Pis: {EXPECTED_MIDDLE_IDS}, Offline timeout: {int(MIDDLE_OFFLINE_TIMEOUT_S)}s)"
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down Top Node.")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()