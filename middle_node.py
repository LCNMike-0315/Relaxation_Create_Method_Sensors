#!/usr/bin/env python3
# Middle-Layer Raspberry Pi Aggregator (3 Middle Pis: MID-01, MID-02, MID-03)
# Reads live room temperature from connected BBC micro:bit via USB Serial,
# receives from 0~10 dynamic Bottom Pis -> Computes Room Context Vectors, Cosine Similarities,
# Conflict Detection, and stateful Room Environment Controls (Music, Color, Aroma, AC) with 25-min cooldown
# -> Sends 15s heartbeats and state changes to Top Pi, and relays capture commands from Top -> Bottom Pis.

from __future__ import annotations

import asyncio
import atexit
import csv
import glob
import json
import math
import mmap
import os
import random
import re
import shutil
import socket
import struct
import subprocess
import threading
import time
import platform
import urllib.error
import urllib.request
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

# --- CONFIGURATION ---
MIDDLE_ID = os.getenv("MIDDLE_ID") or socket.gethostname().upper()
LISTEN_PORT = int(os.getenv("MIDDLE_PORT", "8001"))
BOTTOM_CONTROL_PORT = int(os.getenv("SIM_CONTROL_PORT", "8002"))
TOP_URL_FILE = Path("top_url.txt")
OUT_DIR = Path("data")
ACTIVE_TIMEOUT_S = 40.0     # Bottom Pi removed from active list if silent > 40s
SYNC_INTERVAL_S = 15.0      # Periodic heartbeat/roster sync to Top Pi (Top marks offline > 45s)
BLE_SCAN_INTERVAL_S = 3.0   # BLE proximity scan cadence (if bleak is installed)
ENV_COOLDOWN_S = float(os.getenv("ENV_COOLDOWN_S", str(25 * 60)))  # 25-minute environment tuning cooldown

# --- MICRO:BIT SERIAL CONFIGURATION ---
MICROBIT_PORT = os.getenv("MICROBIT_PORT", "").strip()  # Auto-detects /dev/ttyACM* if empty
MICROBIT_BAUD = int(os.getenv("MICROBIT_BAUD", "115200"))
MICROBIT_STALE_S = float(os.getenv("MICROBIT_STALE_S", "30.0"))

# --- CONTEXT & ENVIRONMENTAL CONTROL PARAMETERS ---
INDICATOR_WEIGHTS = [0.4, 0.3, 0.2, 0.1]
COS_SIM_CONFLICT_THRESHOLD = 0.95
EMOTION_CONTROL_THRESHOLD = 0.8
TEMP_THRESHOLD_C = 23.0
ROOM_CAPACITY = 10.0

DEFAULT_RM_TEMP_C = float(os.getenv("RM_TEMP", "23.0"))

# --- LOCAL SPEAKER AUDIO CONFIGURATION ---
MUSIC_DIR = Path(__file__).resolve().parent / "music"
MUSIC_FILES: dict[str, str] = {
    "Anxiety": "anxiety.mp3",
    "Displeasure": "displeasure.mp3",
    "Anger": "anger.mp3",
}

# Emotion -> Multimodal Relaxation Presets
ENVIRONMENT_PRESETS: dict[str, dict[str, str]] = {
    "Anxiety": {
        "music": "Concert Study in E flat Major",
        "color": "Blue",
        "color_hex": "#2563eb",
        "aroma": "Woody",
    },
    "Displeasure": {
        "music": "Wagner: Lohengrin Prelude to Act 3",
        "color": "Green",
        "color_hex": "#16a34a",
        "aroma": "Citrus Mint",
    },
    "Anger": {
        "music": "A Midsummer Night's Dream",
        "color": "Yellow",
        "color_hex": "#eab308",
        "aroma": "Mixed (Woody + Citrus Mint)",
    },
    "Random": {
        "music": "Random",
        "color": "Random",
        "color_hex": "#64748b",
        "aroma": "Random",
    },
    "Standby": {
        "music": "None (Standby)",
        "color": "Off",
        "color_hex": "#1e293b",
        "aroma": "Off",
    },
}



# Append-only research event stream. JSONL preserves nested vectors and decision context.
RESEARCH_EVENTS = OUT_DIR / f"{MIDDLE_ID}_research_events.jsonl"
_research_log_lock = threading.Lock()

def research_log(event: str, **fields):
    try:
        OUT_DIR.mkdir(exist_ok=True)
        row = {"timestamp_utc": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
               "unix_time": time.time(), "monotonic_s": time.monotonic(),
               "node_type": "middle", "node_id": MIDDLE_ID, "event": event,
               "thread": threading.current_thread().name, **fields}
        with _research_log_lock, RESEARCH_EVENTS.open("a", encoding="utf-8") as f:
            f.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")
    except Exception as exc:
        print(f"[{MIDDLE_ID}] Research log warning: {exc}")

RECEIVED_HEADER = [
    "received_at", "middle_id", "module_id", "duration_s",
    "eda_peaks_2min", "mean_bpm", "resp_rate_min", "mean_temp_c",
    "adaptability_score"
]


class RoomEnvironmentController:
    """
    Holds the active room environment command (music loop, projector color, aroma, AC).
    Enforces a 25-minute cooldown between active environment changes, while allowing
    immediate transitions out of Standby (first data) and back into Standby (empty/reset).
    In Random mode, every device independently picks via random.choice().
    """

    RANDOM_COLORS: list[tuple[str, str]] = [
        ("Blue", "#2563eb"),
        ("Green", "#16a34a"),
        ("Yellow", "#eab308"),
    ]
    RANDOM_AROMAS: list[str] = [
        "Woody",
        "Citrus Mint",
        "Mixed (Woody + Citrus Mint)",
    ]
    RANDOM_AC_TEMPS: list[float] = [22.0, 25.0]

    def __init__(self):
        self._current_key: tuple[str, float] = ("Standby", 25.0)
        self._last_change_mono: float = 0.0
        self._last_changed_at: str = datetime.now().isoformat(timespec="seconds")
        self._last_deferred_log_mono: float = 0.0
        self._active_track_path: Path | None = None
        self._active_override: dict[str, str] = {}
        self._current_ctrl: dict = self._build_payload(
            "Standby", 25.0, changed=False, cooldown_remaining_s=0.0, pending_setting=None
        )
        self._audio_proc: subprocess.Popen | None = None
        self._current_track: Path | None = None
        self._audio_lock = threading.Lock()

    def _roll_random_devices(self) -> tuple[Path | None, float, dict[str, str]]:
        pool = [MUSIC_DIR / fname for fname in MUSIC_FILES.values() if (MUSIC_DIR / fname).exists()]
        dedicated = MUSIC_DIR / "random.mp3"
        if dedicated.exists():
            pool.append(dedicated)

        track = random.choice(pool) if pool else None
        track_label = f"Random ({track.stem.capitalize()})" if track else "Random (No file)"
        color_name, color_hex = random.choice(self.RANDOM_COLORS)
        aroma_name = random.choice(self.RANDOM_AROMAS)
        ac_temp = random.choice(self.RANDOM_AC_TEMPS)

        return track, ac_temp, {
            "music": track_label,
            "color": f"Random ({color_name})",
            "color_hex": color_hex,
            "aroma": f"Random ({aroma_name})",
        }

    def _build_payload(
        self,
        setting: str,
        ac_target: float,
        changed: bool,
        cooldown_remaining_s: float = 0.0,
        pending_setting: str | None = None,
    ) -> dict:
        preset = dict(ENVIRONMENT_PRESETS.get(setting, ENVIRONMENT_PRESETS["Standby"]))
        if self._active_override:
            preset.update(self._active_override)
        return {
            "device_setting": setting,
            "ac_target_temp_c": ac_target,
            "music": preset["music"],
            "color": preset["color"],
            "color_hex": preset["color_hex"],
            "aroma": preset["aroma"],
            "updated_at": self._last_changed_at,
            "command_changed": changed,
            "cooldown_s": int(ENV_COOLDOWN_S),
            "cooldown_remaining_s": round(max(0.0, cooldown_remaining_s), 1),
            "pending_setting": pending_setting,
        }

    def evaluate(self, state_vector: list[float], current_temp_c: float, has_active_data: bool) -> dict:
        emo_vec = state_vector[:3]
        max_emo = max(emo_vec) if emo_vec else 0.0
        dom_idx = emo_vec.index(max_emo) if emo_vec else 0

        if not has_active_data:
            desired_setting = "Standby"
        elif max_emo > EMOTION_CONTROL_THRESHOLD:
            emotion_map = {0: "Anxiety", 1: "Displeasure", 2: "Anger"}
            desired_setting = emotion_map.get(dom_idx, "Random")
        else:
            desired_setting = "Random"

        now_mono = time.monotonic()
        active_setting, active_temp = self._current_key
        elapsed = (now_mono - self._last_change_mono) if self._last_change_mono > 0.0 else ENV_COOLDOWN_S
        remaining = max(0.0, ENV_COOLDOWN_S - elapsed) if active_setting != "Standby" else 0.0

        # Keep current Random AC temp steady during the 25-minute cooldown; re-roll once expired
        if desired_setting == "Random":
            if active_setting == "Random" and elapsed < ENV_COOLDOWN_S:
                desired_temp = active_temp
                reroll_random = False
            else:
                desired_temp = active_temp
                reroll_random = True
        else:
            desired_temp = 22.0 if current_temp_c >= TEMP_THRESHOLD_C else 25.0
            reroll_random = False

        desired_key = (desired_setting, desired_temp)

        if desired_key == self._current_key and not reroll_random:
            self._current_ctrl = self._build_payload(
                active_setting,
                active_temp,
                changed=False,
                cooldown_remaining_s=remaining,
                pending_setting=None,
            )
            return dict(self._current_ctrl)

        bypass_cooldown = (desired_setting == "Standby") or (active_setting == "Standby")
        if bypass_cooldown or elapsed >= ENV_COOLDOWN_S:
            if desired_setting == "Random":
                track_path, chosen_temp, override = self._roll_random_devices()
                self._active_track_path = track_path
                self._active_override = override
                applied_temp = chosen_temp
            elif desired_setting in MUSIC_FILES:
                candidate = MUSIC_DIR / MUSIC_FILES[desired_setting]
                self._active_track_path = candidate if candidate.exists() else None
                self._active_override = {}
                applied_temp = desired_temp
            else:
                self._active_track_path = None
                self._active_override = {}
                applied_temp = desired_temp

            self._current_key = (desired_setting, applied_temp)
            self._last_change_mono = 0.0 if desired_setting == "Standby" else now_mono
            self._last_changed_at = datetime.now().isoformat(timespec="seconds")
            next_cd = ENV_COOLDOWN_S if desired_setting != "Standby" else 0.0
            self._current_ctrl = self._build_payload(
                desired_setting,
                applied_temp,
                changed=True,
                cooldown_remaining_s=next_cd,
                pending_setting=None,
            )
            print(
                f"[{MIDDLE_ID}] Env Command -> State={desired_setting} | "
                f"Music='{self._current_ctrl['music']}' | "
                f"Color={self._current_ctrl['color']} | "
                f"Aroma={self._current_ctrl['aroma']} | AC={applied_temp}°C"
            )
            self._dispatch_hardware_hooks(self._current_ctrl)
            research_log("environment_state_change", state_vector=state_vector, room_temp_c=current_temp_c, has_active_data=has_active_data, previous_state=active_setting, previous_ac_target_c=active_temp, desired_state=desired_setting, applied_state=self._current_ctrl, cooldown_bypassed=bypass_cooldown, music_file=str(self._active_track_path) if self._active_track_path else None)
            research_log("environment_hardware_dispatch", requested_state=desired_setting, color_hex=self._current_ctrl.get("color_hex"), audio_process_running=bool(self._audio_proc is not None and self._audio_proc.poll() is None), audio_track=str(self._current_track) if self._current_track else None)
        else:
            if (now_mono - self._last_deferred_log_mono) >= 60.0:
                print(
                    f"[{MIDDLE_ID}] Env Cooldown active ({int(remaining)}s left): "
                    f"holding '{active_setting}' (deferred '{desired_setting}')"
                )
                self._last_deferred_log_mono = now_mono
            self._current_ctrl = self._build_payload(
                active_setting,
                active_temp,
                changed=False,
                cooldown_remaining_s=remaining,
                pending_setting=desired_setting,
            )
            research_log("environment_change_deferred", active_state=active_setting, requested_state=desired_setting, cooldown_remaining_s=remaining, state_vector=state_vector, room_temp_c=current_temp_c)

        return dict(self._current_ctrl)

    def _set_hdmi_color(self, hex_color: str):
        """Paint every available Raspberry Pi framebuffer (fb0, fb1, ...)."""
        try:
            blink = Path("/sys/class/graphics/fbcon/cursor_blink")
            if blink.exists():
                blink.write_text("0")

            tty1 = Path("/dev/tty1")
            if tty1.exists():
                tty1.write_bytes(b"\033[?25l")

            hc = (hex_color or "#000000").strip().lstrip("#")
            if len(hc) != 6:
                raise ValueError(f"Invalid RGB color: {hex_color!r}")
            r, g, b = (int(hc[i:i + 2], 16) for i in (0, 2, 4))

            graphics_dir = Path("/sys/class/graphics")
            framebuffer_paths = sorted(
                graphics_dir.glob("fb[0-9]*"),
                key=lambda item: int(item.name[2:]) if item.name[2:].isdigit() else 999,
            )
            painted = 0

            for sysd in framebuffer_paths:
                fb = Path("/dev") / sysd.name
                if not fb.exists():
                    continue
                try:
                    (sysd / "blank").write_text("0")
                    w, h = map(int, (sysd / "virtual_size").read_text().strip().split(","))
                    bpp = int((sysd / "bits_per_pixel").read_text().strip())
                    stride = int((sysd / "stride").read_text().strip())

                    if bpp == 32:
                        pixel = bytes((b, g, r, 0xFF))
                    elif bpp == 24:
                        pixel = bytes((b, g, r))
                    elif bpp == 16:
                        pixel = struct.pack("<H", ((r >> 3) << 11) | ((g >> 2) << 5) | (b >> 3))
                    else:
                        print(f"[{MIDDLE_ID}] HDMI framebuffer {sysd.name}: unsupported pixel format ({bpp} bpp)")
                        continue

                    row = (pixel * w)[:stride].ljust(stride, b"\x00")
                    frame = row * h
                    fd = os.open(str(fb), os.O_RDWR)
                    try:
                        with mmap.mmap(fd, len(frame), flags=mmap.MAP_SHARED, prot=mmap.PROT_WRITE) as fb_map:
                            fb_map.seek(0)
                            fb_map.write(frame)
                            fb_map.flush()
                    finally:
                        os.close(fd)
                    painted += 1
                except (OSError, ValueError, IndexError) as exc:
                    print(f"[{MIDDLE_ID}] HDMI framebuffer warning ({sysd.name}): {exc}")

            if painted == 0:
                print(f"[{MIDDLE_ID}] HDMI framebuffer warning: no framebuffer painted")
        except Exception as exc:
            print(f"[{MIDDLE_ID}] HDMI framebuffer warning: {exc}")

    def _resolve_alsa_device(self) -> str:
        """Use explicit ALSA config first; otherwise identify HDMI-1 or a sole HDMI card."""
        configured_device = os.getenv("ALSA_DEVICE", "").strip()
        if configured_device:
            return configured_device

        configured_card = os.getenv("HDMI_AUDIO_CARD", "").strip()
        if configured_card:
            return f"plughw:CARD={configured_card},DEV=0"

        try:
            result = subprocess.run(
                ["aplay", "-l"], check=False, capture_output=True, text=True, timeout=4.0
            )
            cards: list[tuple[str, str]] = []
            for line in result.stdout.splitlines():
                match = re.match(r"^card\s+(\d+):\s*([^,]+)", line, re.IGNORECASE)
                if match and "hdmi" in line.lower():
                    cards.append((match.group(1), line))

            if not cards:
                print(f"[{MIDDLE_ID}] Audio warning: no HDMI ALSA card detected; using ALSA default")
                return ""

            hdmi1 = [
                card for card in cards
                if re.search(r"hdmi[- _]?1|vc4hdmi1", card[1], re.IGNORECASE)
            ]
            if len(hdmi1) == 1:
                return f"plughw:CARD={hdmi1[0][0]},DEV=0"
            if len(cards) == 1:
                return f"plughw:CARD={cards[0][0]},DEV=0"

            print(
                f"[{MIDDLE_ID}] Audio warning: multiple HDMI cards are present and HDMI-1 "
                "could not be identified. Set ALSA_DEVICE or HDMI_AUDIO_CARD in the service environment."
            )
        except (OSError, subprocess.SubprocessError) as exc:
            print(f"[{MIDDLE_ID}] Audio device detection warning: {exc}")
        return ""

    def _stop_music_locked(self):
        if self._audio_proc is not None:
            if self._audio_proc.poll() is None:
                self._audio_proc.terminate()
                try:
                    self._audio_proc.wait(timeout=2.0)
                except subprocess.TimeoutExpired:
                    self._audio_proc.kill()
            self._audio_proc = None
        self._current_track = None

    def _dispatch_hardware_hooks(self, ctrl: dict):
        setting = ctrl.get("device_setting", "Standby")
        hdmi_hex = "#000000" if setting == "Standby" else ctrl.get("color_hex", "#000000")
        self._set_hdmi_color(hdmi_hex)
        track_path = self._active_track_path

        with self._audio_lock:
            if (
                track_path is not None
                and track_path == self._current_track
                and self._audio_proc is not None
                and self._audio_proc.poll() is None
            ):
                return

            self._stop_music_locked()
            if track_path is None:
                if setting != "Standby":
                    print(f"[{MIDDLE_ID}] Audio warning: no track found for state '{setting}' in {MUSIC_DIR}")
                return

            cmd = [
                "mpg123", "-q", "--loop", "-1",
                "-o", "alsa", "--buffer", "2048", "-r", "48000", "-f", "14000",
            ]
            alsa_dev = self._resolve_alsa_device()
            if alsa_dev:
                cmd.extend(["-a", alsa_dev])
            cmd.append(str(track_path))

            try:
                self._audio_proc = subprocess.Popen(
                    cmd,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
                self._current_track = track_path
                target = alsa_dev or "ALSA default"
                print(f"[{MIDDLE_ID}] Speaker looping: {track_path.name} (state={setting}, output={target})")
            except FileNotFoundError:
                self._audio_proc = None
                self._current_track = None
                print(f"[{MIDDLE_ID}] Audio error: mpg123 is not installed.")

    def reset(self):
        self._current_key = ("Standby", 25.0)
        self._last_change_mono = 0.0
        self._last_changed_at = datetime.now().isoformat(timespec="seconds")
        self._active_track_path = None
        self._active_override = {}
        self._current_ctrl = self._build_payload(
            "Standby", 25.0, changed=False, cooldown_remaining_s=0.0, pending_setting=None
        )
        self._set_hdmi_color("#000000")
        with self._audio_lock:
            self._stop_music_locked()

START_MONO = time.monotonic()
heartbeat_seq = 0
state_lock = threading.Lock()
active_nodes: dict[str, dict] = {}
env_controller = RoomEnvironmentController()
atexit.register(env_controller.reset)
latest_rm_temp_c: float = DEFAULT_RM_TEMP_C
latest_rm_temp_source: str = "default"
latest_rm_temp_ts: float = 0.0


def read_room_temperature() -> tuple[float, str]:
    now = time.time()
    with state_lock:
        if latest_rm_temp_source == "microbit" and (now - latest_rm_temp_ts) <= MICROBIT_STALE_S:
            return round(latest_rm_temp_c, 2), "microbit"
        return round(DEFAULT_RM_TEMP_C, 2), "default"


def _parse_microbit_temp(line: str) -> float | None:
    text = line.strip()
    if not text:
        return None
    val: float | None = None
    if text.startswith("{"):
        try:
            obj = json.loads(text)
            if isinstance(obj, dict):
                for key in ("rm_temp_c", "temp", "temperature", "t"):
                    if key in obj and obj[key] is not None:
                        val = float(obj[key])
                        break
        except (ValueError, TypeError):
            return None
    else:
        m = re.search(r"(-?\d+(?:\.\d+)?)", text)
        if m:
            try:
                val = float(m.group(1))
            except ValueError:
                return None

    if val is not None and -10.0 <= val <= 60.0:
        return round(val, 2)
    return None


def _detect_microbit_port() -> str:
    if MICROBIT_PORT:
        return MICROBIT_PORT
    candidates = sorted(glob.glob("/dev/ttyACM*") + glob.glob("/dev/ttyUSB*"))
    return candidates[0] if candidates else ""


def cosine_similarity(v1: list[float], v2: list[float]) -> float:
    dot = sum(a * b for a, b in zip(v1, v2))
    n1 = math.sqrt(sum(a * a for a in v1))
    n2 = math.sqrt(sum(b * b for b in v2))
    return dot / (n1 * n2) if (n1 > 0 and n2 > 0) else 0.0


def control_room_devices(state_vector: list[float], current_temp_c: float, has_active_data: bool = True) -> dict:
    return env_controller.evaluate(state_vector, current_temp_c, has_active_data=has_active_data)


def compute_room_context_locked(rm_temp_c: float) -> dict:
    ids_with_vecs = []
    norm_by_id: dict[str, list[float]] = {}
    score_by_id: dict[str, float] = {}

    for mod_id in sorted(active_nodes.keys()):
        r = active_nodes[mod_id].get("latest_reading")
        if r and isinstance(r.get("norm_vec"), list) and len(r["norm_vec"]) >= 4:
            ids_with_vecs.append(mod_id)
            norm_by_id[mod_id] = [float(x) for x in r["norm_vec"][:4]]
            score_by_id[mod_id] = float(r.get("adaptability_score", 0.0))

    crowdedness = round(len(active_nodes) / ROOM_CAPACITY, 2)

    if not ids_with_vecs:
        zero_vec = [0.0, 0.0, 0.0, 0.0]
        return {
            "evaluated_count": 0,
            "rm_temp_c": rm_temp_c,
            "crowdedness": crowdedness,
            "strategy_vectors": {
                "Equality": zero_vec,
                "Equality With Weight": zero_vec,
                "Fairness": zero_vec,
            },
            "cosine_similarity": {
                "Equality": None,
                "Equality With Weight": None,
                "Fairness": None,
            },
            "conflict_detected": False,
            "conflict_outlier": None,
            "priority_weights": {},
            "fairness_target": None,
            "room_control": control_room_devices(zero_vec, rm_temp_c, has_active_data=False),
        }

    n = len(ids_with_vecs)
    pri_equality = [1.0] * n

    total_score = sum(score_by_id[pid] for pid in ids_with_vecs)
    if total_score == 0 or n == 1:
        pri_eq_weight = [1.0] * n
    else:
        pri_eq_weight = [1.0 - (score_by_id[pid] / total_score) for pid in ids_with_vecs]

    fairness_target = min(ids_with_vecs, key=lambda pid: score_by_id[pid])
    pri_fairness = [1.0 if pid == fairness_target else 0.0 for pid in ids_with_vecs]

    strategy_pri_map = {
        "Equality": pri_equality,
        "Equality With Weight": pri_eq_weight,
        "Fairness": pri_fairness,
    }

    strategy_vectors: dict[str, list[float]] = {}
    for strat_name, pris in strategy_pri_map.items():
        vec = []
        for j in range(4):
            weighted_sum = sum(pris[i] * norm_by_id[ids_with_vecs[i]][j] for i in range(n))
            vec.append(round(INDICATOR_WEIGHTS[j] * weighted_sum, 4))
        strategy_vectors[strat_name] = vec

    group_emo_sum = [
        sum(norm_by_id[pid][j] for pid in ids_with_vecs)
        for j in range(3)
    ]

    cos_sims: dict[str, float] = {}
    conflict_detected = False
    for strat_name, vec in strategy_vectors.items():
        sim = round(cosine_similarity(vec[:3], group_emo_sum), 4)
        cos_sims[strat_name] = sim
        if sum(group_emo_sum) > 0 and sim < COS_SIM_CONFLICT_THRESHOLD:
            conflict_detected = True

    room_control = control_room_devices(
        strategy_vectors["Equality With Weight"],
        rm_temp_c,
        has_active_data=True,
    )

    priority_weights = {
        pid: round(pri_eq_weight[idx], 3)
        for idx, pid in enumerate(ids_with_vecs)
    }

    return {
        "evaluated_count": n,
        "rm_temp_c": rm_temp_c,
        "crowdedness": crowdedness,
        "strategy_vectors": strategy_vectors,
        "cosine_similarity": cos_sims,
        "conflict_detected": conflict_detected,
        "conflict_outlier": fairness_target if conflict_detected else None,
        "priority_weights": priority_weights,
        "fairness_target": fairness_target,
        "room_control": room_control,
    }


def get_top_url() -> str:
    env_url = os.getenv("TOP_URL", "").strip()
    if env_url:
        return env_url.rstrip("/")
    if TOP_URL_FILE.exists():
        text = TOP_URL_FILE.read_text(encoding="utf-8").strip()
        if text:
            return text.rstrip("/")
    return ""


def post_json(url: str, payload: dict, timeout: float = 4.0) -> bool:
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return 200 <= resp.status < 300
    except (urllib.error.URLError, TimeoutError, OSError):
        return False


def prune_stale_nodes_locked(now: float):
    stale_ids = [
        mid for mid, info in active_nodes.items()
        if (now - info["last_seen"]) > ACTIVE_TIMEOUT_S
    ]
    for mid in stale_ids:
        del active_nodes[mid]
        print(f"[{MIDDLE_ID}] Bottom node detached (timeout): {mid}")


def build_group_packet_locked(event_type: str, trigger_module: str | None = None) -> dict:
    global heartbeat_seq
    now = time.time()
    prune_stale_nodes_locked(now)
    heartbeat_seq += 1

    if latest_rm_temp_source == "microbit" and (now - latest_rm_temp_ts) <= MICROBIT_STALE_S:
        rm_temp_c = round(latest_rm_temp_c, 2)
        rm_temp_source = "microbit"
    else:
        rm_temp_c = round(DEFAULT_RM_TEMP_C, 2)
        rm_temp_source = "default"

    context_analysis = compute_room_context_locked(rm_temp_c)
    if event_type != "status_query":
        research_log("room_context_calculated", event_type=event_type, trigger_module=trigger_module, room_temp_c=rm_temp_c, room_temp_source=latest_rm_temp_source, active_module_ids=sorted(active_nodes), context_analysis=context_analysis, participant_readings={mid: info.get("latest_reading") for mid, info in active_nodes.items() if info.get("latest_reading") is not None})

    readings = [
        info["latest_reading"]
        for info in active_nodes.values()
        if info["latest_reading"] is not None
    ]

    recording_ids = sorted(
        mid for mid, info in active_nodes.items()
        if info.get("is_recording", False)
    )

    def avg_field(key: str) -> float | None:
        vals = [r[key] for r in readings if r.get(key) is not None]
        return round(sum(vals) / len(vals), 2) if vals else None

    return {
        "timestamp": datetime.now().isoformat(timespec="seconds"),
        "middle_id": MIDDLE_ID,
        "listen_port": LISTEN_PORT,
        "online": True,
        "heartbeat_seq": heartbeat_seq,
        "heartbeat_interval_s": SYNC_INTERVAL_S,
        "uptime_s": round(time.monotonic() - START_MONO, 1),
        "event": event_type,
        "trigger_module": trigger_module,
        "rm_temp_c": rm_temp_c,
        "rm_temp_source": rm_temp_source,
        "active_bottom_count": len(active_nodes),
        "reporting_bottom_count": len(readings),
        "active_module_ids": sorted(active_nodes.keys()),
        "recording_module_ids": recording_ids,
        "group_summary": {
            "mean_eda_peaks_2min": avg_field("eda_peaks_2min"),
            "mean_bpm": avg_field("mean_bpm"),
            "mean_resp_rate_min": avg_field("resp_rate_min"),
            "mean_temp_c": avg_field("mean_temp_c"),
        },
        "context_analysis": context_analysis,
        "bottom_nodes": {
            mid: {
                "ip": info["ip"],
                "last_seen_ago_s": round(now - info["last_seen"], 1),
                "is_recording": bool(info.get("is_recording", False)),
                "recording_elapsed_s": round(float(info.get("recording_elapsed_s", 0.0)), 1),
                "sim_mode": bool(info.get("sim_mode", False)),
                "latest_reading": info["latest_reading"],
            }
            for mid, info in sorted(active_nodes.items())
        },
    }


def forward_to_top(packet: dict) -> bool:
    top_url = get_top_url()
    if not top_url:
        return False
    return post_json(f"{top_url}/api/middle", packet)


def relay_capture_to_bottoms(cmd_payload: dict) -> dict:
    """Relays Top Pi's capture command immediately to all connected Bottom Pis (Middle Pi does not count time)."""
    with state_lock:
        prune_stale_nodes_locked(time.time())
        targets = {mid: info["ip"] for mid, info in sorted(active_nodes.items())}

    forward_body = {
        "command_id": cmd_payload.get("command_id"),
        "top_id": cmd_payload.get("top_id", ""),
        "middle_id": MIDDLE_ID,
        "source": cmd_payload.get("source", "top_command"),
        "issued_at": cmd_payload.get("issued_at", datetime.now().isoformat(timespec="seconds")),
    }

    triggered = []
    unreachable = []
    res_lock = threading.Lock()

    def _send_to_mod(mod_id: str, b_ip: str):
        ok = post_json(f"http://{b_ip}:{BOTTOM_CONTROL_PORT}/api/trigger_capture", forward_body, timeout=3.0)
        with res_lock:
            if ok:
                triggered.append(mod_id)
            else:
                unreachable.append(mod_id)

    threads = [
        threading.Thread(target=_send_to_mod, args=(mod_id, b_ip), daemon=True)
        for mod_id, b_ip in targets.items()
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=4.0)

    triggered.sort()
    unreachable.sort()
    print(
        f"[{MIDDLE_ID}] Capture Command #{forward_body['command_id']} ({forward_body['source']}) "
        f"-> Triggered: {triggered} | Unreachable: {unreachable}"
    )
    return {
        "ok": True,
        "middle_id": MIDDLE_ID,
        "triggered_modules": triggered,
        "unreachable_modules": unreachable,
    }


def microbit_serial_worker(stop_event: threading.Event):
    global latest_rm_temp_c, latest_rm_temp_source, latest_rm_temp_ts
    try:
        import serial  # type: ignore
    except ImportError:
        print(f"[{MIDDLE_ID}] pyserial not installed; using default RmTemp={DEFAULT_RM_TEMP_C}°C.")
        return

    warned_missing = False
    while not stop_event.is_set():
        port = _detect_microbit_port()
        if not port:
            if not warned_missing:
                print(f"[{MIDDLE_ID}] No micro:bit serial port found; waiting...")
                warned_missing = True
            stop_event.wait(3.0)
            continue

        warned_missing = False
        first_reading = True
        last_logged_temp: float | None = None
        try:
            with serial.Serial(port, MICROBIT_BAUD, timeout=2.0) as ser:
                research_log("room_temperature_sensor_connected", port=port, baud=MICROBIT_BAUD)
                print(f"[{MIDDLE_ID}] micro:bit serial connected on {port} @ {MICROBIT_BAUD} baud")
                while not stop_event.is_set():
                    raw = ser.readline()
                    if not raw:
                        continue
                    line = raw.decode("utf-8", errors="ignore").strip()
                    temp_val = _parse_microbit_temp(line)
                    if temp_val is None:
                        continue

                    now = time.time()
                    sync_pkt = None
                    with state_lock:
                        latest_rm_temp_c = temp_val
                        latest_rm_temp_source = "microbit"
                        latest_rm_temp_ts = now
                        if first_reading:
                            sync_pkt = build_group_packet_locked(event_type="microbit_connected")

                    if first_reading:
                        print(f"[{MIDDLE_ID}] Live micro:bit temperature active: {temp_val}°C")
                        last_logged_temp = temp_val
                        first_reading = False
                        if sync_pkt is not None:
                            threading.Thread(target=forward_to_top, args=(sync_pkt,), daemon=True).start()
                    elif last_logged_temp is not None and abs(temp_val - last_logged_temp) >= 0.5:
                        print(f"[{MIDDLE_ID}] micro:bit RmTemp updated: {temp_val}°C")
                        last_logged_temp = temp_val
        except Exception as exc:
            research_log("room_temperature_sensor_error", port=port, error=str(exc))
            print(f"[{MIDDLE_ID}] micro:bit serial disconnected ({exc}); retrying in 3s...")
            stop_event.wait(3.0)


def reset_middle_and_bottoms() -> dict:
    research_log("reset_requested", warning="Reset clears local experiment files and bottom-node data")
    """Clears Middle Pi received CSVs, resets cached readings, and triggers /reset on connected Bottom Pis."""
    with state_lock:
        bottom_targets = {mid: info["ip"] for mid, info in active_nodes.items()}
        for info in active_nodes.values():
            info["latest_reading"] = None
        env_controller.reset()

    if OUT_DIR.exists():
        for item in OUT_DIR.iterdir():
            if item.name.endswith("_research_events.jsonl"):
                continue
            try:
                if item.is_dir():
                    shutil.rmtree(item)
                else:
                    item.unlink()
            except OSError:
                pass
    OUT_DIR.mkdir(exist_ok=True)

    cleared_bottoms = []
    for mod_id, b_ip in sorted(bottom_targets.items()):
        if post_json(f"http://{b_ip}:{BOTTOM_CONTROL_PORT}/reset", {}, timeout=2.5):
            cleared_bottoms.append(mod_id)

    with state_lock:
        packet = build_group_packet_locked(event_type="reset")
    forward_to_top(packet)

    research_log("reset_completed", reset_bottoms=cleared_bottoms)
    print(f"[{MIDDLE_ID}] Cleared local data and reset bottom nodes: {cleared_bottoms}")
    return {"ok": True, "middle_id": MIDDLE_ID, "cleared_bottoms": cleared_bottoms}


def periodic_top_sync(stop_event: threading.Event):
    last_warn_mono = 0.0
    while not stop_event.is_set():
        with state_lock:
            packet = build_group_packet_locked(event_type="heartbeat")
        top_url = get_top_url()
        ok = forward_to_top(packet)
        research_log("top_sync", success=ok, event_type=packet.get("event"), heartbeat_seq=packet.get("heartbeat_seq"), active_bottom_count=packet.get("active_bottom_count"), recording_module_ids=packet.get("recording_module_ids"), top_url=top_url or None)
        if not ok:
            now_mono = time.monotonic()
            if (now_mono - last_warn_mono) >= 60.0:
                reason = "top_url.txt not set" if not top_url else f"Top Pi unreachable ({top_url})"
                print(f"[{MIDDLE_ID}] Heartbeat warning: {reason}")
                last_warn_mono = now_mono
        stop_event.wait(SYNC_INTERVAL_S)


def ble_scanner_worker(stop_event: threading.Event):
    try:
        from bleak import BleakScanner  # type: ignore
    except ImportError:
        print(f"[{MIDDLE_ID}] BLE scanner disabled (bleak not installed).")
        return

    print(f"[{MIDDLE_ID}] BLE scanner active (bleak).")
    last_log_t = 0.0

    async def _scan_loop():
        nonlocal last_log_t
        while not stop_event.is_set():
            top_url = get_top_url()
            if top_url:
                try:
                    devices = await BleakScanner.discover(timeout=2.5, return_adv=True)
                    readings = {}
                    for _addr, (dev, adv) in devices.items():
                        name = (adv.local_name or dev.name or "").strip().upper()
                        if name.startswith("MOD-"):
                            readings[name] = adv.rssi
                    if readings:
                        now = time.time()
                        research_log("ble_scan", readings=readings, top_url=top_url)
                        if (now - last_log_t) >= 15.0:
                            print(f"[{MIDDLE_ID}] BLE RSSI detected: {readings}")
                            last_log_t = now
                        post_json(
                            f"{top_url}/api/ble_scan",
                            {"middle_id": MIDDLE_ID, "readings": readings},
                            timeout=2.5,
                        )
                except Exception:
                    pass
            await asyncio.sleep(BLE_SCAN_INTERVAL_S)

    try:
        asyncio.run(_scan_loop())
    except Exception:
        pass


MIDDLE_DASHBOARD_HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Room Environment Control — Middle Node</title>
<style>
  body { background:#0b1120; color:#e2e8f0; font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif; margin:0; padding:24px; }
  h1 { font-size:20px; margin:0 0 6px 0; }
  .sub { font-size:12px; color:#94a3b8; margin-bottom:18px; }
  .grid { display:grid; grid-template-columns:repeat(auto-fit, minmax(240px, 1fr)); gap:14px; max-width:960px; }
  .card { background:#111827; border:1px solid #1f2937; border-radius:10px; padding:16px; }
  .lbl { font-size:11px; text-transform:uppercase; letter-spacing:0.05em; color:#94a3b8; margin-bottom:6px; }
  .val { font-size:18px; font-weight:700; color:#f8fafc; display:flex; align-items:center; gap:10px; }
  .swatch { width:20px; height:20px; border-radius:6px; border:1px solid #475569; display:inline-block; }
  .meta { margin-top:18px; font-size:12px; color:#94a3b8; }
  a { color:#60a5fa; text-decoration:none; }
</style>
</head>
<body>
  <h1 id="title">Middle Node — Room Environment Control</h1>
  <div class="sub" id="sub">Loading...</div>
  <div class="grid">
    <div class="card"><div class="lbl">Emotion Mode / State</div><div class="val" id="mode">-</div></div>
    <div class="card"><div class="lbl">Speaker (Looping Music)</div><div class="val" id="music">-</div></div>
    <div class="card"><div class="lbl">Projector / LED Color</div><div class="val" id="color">-</div></div>
    <div class="card"><div class="lbl">Aroma Diffuser</div><div class="val" id="aroma">-</div></div>
    <div class="card"><div class="lbl">Room Temp / AC Target</div><div class="val" id="temp">-</div></div>
    <div class="card"><div class="lbl">Active Participants</div><div class="val" id="mods">-</div></div>
  </div>
  <div class="meta">Projector Fullscreen Color View: <a href="/projector" target="_blank">/projector</a></div>
<script>
async function refresh() {
  const res = await fetch('/api/status');
  const d = await res.json();
  const ctx = d.context_analysis || {};
  const ctrl = ctx.room_control || {};
  const cd = ctrl.cooldown_remaining_s > 0 ? ` | Cooldown: ${Math.ceil(ctrl.cooldown_remaining_s)}s` : '';
  document.getElementById('title').textContent = `${d.middle_id} — Room Environment Control`;
  document.getElementById('sub').textContent = `Last command change: ${ctrl.updated_at || '-'} | Conflict: ${ctx.conflict_detected ? 'YES (' + ctx.conflict_outlier + ')' : 'No'}${cd}`;
  document.getElementById('mode').textContent = ctrl.device_setting || 'Standby';
  document.getElementById('music').textContent = ctrl.music || 'None (Standby)';
  document.getElementById('color').innerHTML = `<span class="swatch" style="background:${ctrl.color_hex || '#1e293b'}"></span><span>${ctrl.color || 'Off'}</span>`;
  document.getElementById('aroma').textContent = ctrl.aroma || 'Off';
  const src = d.rm_temp_source === 'microbit' ? ' (micro:bit)' : '';
  document.getElementById('temp').textContent = `${d.rm_temp_c}°C${src} → AC ${ctrl.ac_target_temp_c ?? 22}°C`;
  document.getElementById('mods').textContent = (d.active_module_ids && d.active_module_ids.length) ? d.active_module_ids.join(', ') : 'None';
}
refresh();
setInterval(refresh, 2000);
</script>
</body>
</html>
"""

PROJECTOR_HTML = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Projector Color Output</title>
<style>
  html, body { margin:0; padding:0; width:100%; height:100%; background:#1e293b; transition:background-color 0.8s ease; }
</style>
</head>
<body>
<script>
async function pollColor() {
  try {
    const res = await fetch('/api/status');
    const d = await res.json();
    const ctrl = (d.context_analysis || {}).room_control || {};
    document.body.style.backgroundColor = ctrl.color_hex || '#1e293b';
  } catch (e) {}
}
pollColor();
setInterval(pollColor, 1500);
</script>
</body>
</html>
"""


class MiddleHandler(BaseHTTPRequestHandler):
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
        if self.path == "/":
            self._send_html(MIDDLE_DASHBOARD_HTML)
        elif self.path == "/projector":
            self._send_html(PROJECTOR_HTML)
        elif self.path == "/api/status":
            with state_lock:
                packet = build_group_packet_locked(event_type="status_query")
            self._send_json(200, packet)
        else:
            self._send_json(404, {"error": "Not found"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        try:
            data = json.loads(self.rfile.read(length).decode("utf-8")) if length > 0 else {}
        except json.JSONDecodeError:
            self._send_json(400, {"error": "Invalid JSON"})
            return

        client_ip = self.client_address[0]
        now = time.time()

        if self.path == "/api/trigger_capture":
            research_log("capture_command_received", command=data, client_ip=client_ip)
            res = relay_capture_to_bottoms(data)
            research_log("capture_command_relay_result", command_id=data.get("command_id"), result=res)
            self._send_json(200, res)
            return

        if self.path == "/api/reset":
            res = reset_middle_and_bottoms()
            self._send_json(200, res)
            return

        if self.path == "/api/heartbeat":
            mod_id = str(data.get("module_id", "")).strip().upper()
            if not mod_id:
                self._send_json(400, {"error": "Missing module_id"})
                return

            hb_reading = data.get("latest_reading")
            rec_active = bool(data.get("is_recording", False))
            rec_elapsed = float(data.get("recording_elapsed_s", 0.0))
            sim_flag = bool(data.get("sim_mode", False))

            immediate_packet = None
            with state_lock:
                is_new = mod_id not in active_nodes
                prev_rec = active_nodes[mod_id].get("is_recording", False) if not is_new else False

                if is_new:
                    active_nodes[mod_id] = {
                        "last_seen": now,
                        "ip": client_ip,
                        "is_recording": rec_active,
                        "recording_elapsed_s": rec_elapsed,
                        "sim_mode": sim_flag,
                        "latest_reading": hb_reading if isinstance(hb_reading, dict) else None,
                    }
                else:
                    active_nodes[mod_id]["last_seen"] = now
                    active_nodes[mod_id]["ip"] = client_ip
                    active_nodes[mod_id]["is_recording"] = rec_active
                    active_nodes[mod_id]["recording_elapsed_s"] = rec_elapsed
                    active_nodes[mod_id]["sim_mode"] = sim_flag
                    active_nodes[mod_id]["latest_reading"] = hb_reading if isinstance(hb_reading, dict) else None

                count = len(active_nodes)
                if is_new or prev_rec != rec_active:
                    immediate_packet = build_group_packet_locked(
                        event_type="capture_state",
                        trigger_module=mod_id,
                    )

            if is_new:
                print(f"[{MIDDLE_ID}] Bottom node attached: {mod_id} ({client_ip}) | Active count: {count}")
            if immediate_packet is not None:
                research_log("bottom_recording_state", module_id=mod_id, client_ip=client_ip, is_new=is_new, recording=rec_active, elapsed_s=rec_elapsed, sim_mode=sim_flag, latest_reading=hb_reading)
                if not is_new:
                    print(f"[{MIDDLE_ID}] {mod_id} recording state -> {'START' if rec_active else 'STOP'}")
                threading.Thread(target=forward_to_top, args=(immediate_packet,), daemon=True).start()

            self._send_json(200, {"ok": True, "middle_id": MIDDLE_ID, "active_count": count})

        elif self.path == "/api/detach":
            mod_id = str(data.get("module_id", "")).strip().upper()
            if not mod_id:
                self._send_json(400, {"error": "Missing module_id"})
                return

            packet = None
            with state_lock:
                existed = mod_id in active_nodes
                if existed:
                    del active_nodes[mod_id]
                    packet = build_group_packet_locked(event_type="detach", trigger_module=mod_id)
                count = len(active_nodes)

            if existed and packet is not None:
                research_log("bottom_detached", module_id=mod_id, reason="room_switch", client_ip=client_ip)
                print(f"[{MIDDLE_ID}] Bottom node detached (room switch): {mod_id} | Active count: {count}")
                forward_to_top(packet)
            self._send_json(200, {"ok": True, "middle_id": MIDDLE_ID, "active_count": count})

        elif self.path == "/api/bottom":
            mod_id = str(data.get("module_id", "")).strip().upper()
            if not mod_id:
                self._send_json(400, {"error": "Missing module_id"})
                return

            with state_lock:
                if mod_id not in active_nodes:
                    active_nodes[mod_id] = {
                        "last_seen": now,
                        "ip": client_ip,
                        "is_recording": False,
                        "recording_elapsed_s": 0.0,
                        "sim_mode": False,
                        "latest_reading": data,
                    }
                else:
                    active_nodes[mod_id]["last_seen"] = now
                    active_nodes[mod_id]["ip"] = client_ip
                    active_nodes[mod_id]["is_recording"] = False
                    active_nodes[mod_id]["recording_elapsed_s"] = 0.0
                    active_nodes[mod_id]["latest_reading"] = data

                OUT_DIR.mkdir(exist_ok=True)
                csv_path = OUT_DIR / f"{MIDDLE_ID}_received.csv"
                write_header = not csv_path.exists()
                with open(csv_path, "a", newline="") as cf:
                    cw = csv.writer(cf)
                    if write_header:
                        cw.writerow(RECEIVED_HEADER)
                    cw.writerow([
                        datetime.now().isoformat(timespec="seconds"),
                        MIDDLE_ID,
                        mod_id,
                        data.get("duration_s", ""),
                        data.get("eda_peaks_2min", ""),
                        data.get("mean_bpm", ""),
                        data.get("resp_rate_min", ""),
                        data.get("mean_temp_c", ""),
                        data.get("adaptability_score", ""),
                    ])

                packet = build_group_packet_locked(event_type="reading", trigger_module=mod_id)

            research_log("bottom_session_received", client_ip=client_ip, module_id=mod_id, payload=data, room_context=packet.get("context_analysis"), group_summary=packet.get("group_summary"))
            sent_top = forward_to_top(packet)
            research_log("top_forward_result", module_id=mod_id, success=sent_top, top_url=get_top_url(), event_type="reading")
            gs = packet["group_summary"]
            ctx = packet["context_analysis"]
            print(
                f"[{MIDDLE_ID}] Reading from {mod_id} | Active={packet['active_bottom_count']} "
                f"| Avg(EDA={gs['mean_eda_peaks_2min']}, BPM={gs['mean_bpm']}, "
                f"Resp={gs['mean_resp_rate_min']}, BodyTemp={gs['mean_temp_c']}) "
                f"| RmTemp={packet['rm_temp_c']}°C ({packet['rm_temp_source']}) "
                f"| Ctrl={ctx['room_control']} | Conflict={ctx['conflict_detected']} "
                f"-> TopPi: {'SENT' if sent_top else 'UNREACHABLE'}"
            )
            self._send_json(200, {"ok": True, "forwarded_to_top": sent_top})

        else:
            self._send_json(404, {"error": "Not found"})


def main():
    OUT_DIR.mkdir(exist_ok=True)
    stop_event = threading.Event()
    threading.Thread(target=microbit_serial_worker, args=(stop_event,), daemon=True).start()
    threading.Thread(target=periodic_top_sync, args=(stop_event,), daemon=True).start()
    threading.Thread(target=ble_scanner_worker, args=(stop_event,), daemon=True).start()

    rm_temp, rm_src = read_room_temperature()
    server = ThreadingHTTPServer(("0.0.0.0", LISTEN_PORT), MiddleHandler)
    print(f"[{MIDDLE_ID}] Listening on 0.0.0.0:{LISTEN_PORT} (RmTemp={rm_temp}°C, source={rm_src}, EnvCooldown={int(ENV_COOLDOWN_S)}s)")
    print(f"[{MIDDLE_ID}] Target Top Pi: {get_top_url() or 'Not configured (set top_url.txt)'}")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nShutting down Middle Node.")
    finally:
        stop_event.set()
        server.server_close()


if __name__ == "__main__":
    main()