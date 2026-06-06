"""
StreamTranslate - Real-time Spanish → English translation for live streaming
Flask backend: audio capture → Whisper STT → DeepL translation → ElevenLabs TTS
+ Kick.com chat (Pusher WebSocket) → translated OBS overlay
+ Optional Kick Developer OAuth (PKCE) to post translations via official API — see README.
"""

import os
import sys
import json
import time
import queue
import base64
import secrets
import hashlib
import threading
import tempfile
import logging
import urllib.parse
import socket as py_socket
import re
from collections import deque
from pathlib import Path

import numpy as np

# ── Optional audio stack ─────────────────────────────────────────────
# On a headless server (e.g. AWS EC2 Linux) PortAudio / libsndfile and any
# microphone/speakers are usually absent. We import them defensively so the
# app still boots and serves the dashboard, Kick chat → overlay, and the
# translation APIs. Real-time mic capture + TTS *playback* require local audio
# hardware and stay disabled on such hosts (voice features report unavailable).


class _NoAudioError(Exception):
    """Raised by the no-audio shim when audio I/O is attempted on a headless host."""


class _NoAudioBackend:
    """Stand-in for sounddevice when it cannot be imported or has no devices."""

    PortAudioError = _NoAudioError

    class _Default:
        device = (None, None)

    default = _Default()

    def query_devices(self, *args, **kwargs):
        raise _NoAudioError("No audio devices available on this host (headless server).")

    def play(self, *args, **kwargs):
        raise _NoAudioError("Audio playback unavailable on this host (headless server).")

    def wait(self, *args, **kwargs):
        return None

    def InputStream(self, *args, **kwargs):
        raise _NoAudioError("Audio input unavailable on this host (headless server).")


try:
    import sounddevice as sd  # type: ignore
    AUDIO_IMPORT_OK = True
    _AUDIO_IMPORT_ERROR: Exception | None = None
except Exception as _audio_imp_exc:  # ImportError, OSError (missing PortAudio), etc.
    sd = _NoAudioBackend()  # type: ignore
    AUDIO_IMPORT_OK = False
    _AUDIO_IMPORT_ERROR = _audio_imp_exc

try:
    import soundfile as sf  # type: ignore
    SOUNDFILE_OK = True
except Exception:
    sf = None  # type: ignore
    SOUNDFILE_OK = False

from flask import (
    Flask,
    render_template,
    jsonify,
    request,
    Response,
    stream_with_context,
    redirect,
    session,
)
from flask_socketio import SocketIO, emit
import openai
import requests
import websocket


def _app_root() -> Path:
    """Directory for config.json and writable data (folder containing the .exe when frozen)."""
    if getattr(sys, "frozen", False):
        return Path(sys.executable).resolve().parent
    return Path(__file__).resolve().parent


def _resource_root() -> Path:
    """Bundled read-only assets (HTML templates). PyInstaller onefile uses _MEIPASS."""
    if getattr(sys, "frozen", False):
        return Path(sys._MEIPASS)
    return Path(__file__).resolve().parent


APP_ROOT = _app_root()
RESOURCE_ROOT = _resource_root()
USAGE_DAILY_PATH = APP_ROOT / "usage_daily.json"

# ─────────────────────────────────────────────
# Logging
# ─────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
log = logging.getLogger("StreamTranslate")

# ─────────────────────────────────────────────
# Config loader
# ─────────────────────────────────────────────
CONFIG_PATH = APP_ROOT / "config.json"


def _cfg_bool(val: object, default: bool = False) -> bool:
    """Stable bool from JSON, hand-edited config, or dashboard."""
    if val is None:
        return default
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        return bool(val)
    s = str(val).strip().lower()
    if s in ("true", "1", "yes", "on"):
        return True
    if s in ("false", "0", "no", "off", ""):
        return False
    return default


def _cfg_int_or_none(val: object) -> int | None:
    """Mic/output device index from dashboard JSON."""
    if val is None or val == "":
        return None
    try:
        return int(val)
    except (TypeError, ValueError):
        return None


def load_config() -> dict:
    """Load configuration from config.json. Returns defaults if file is missing."""
    defaults = {
        "openai_api_key": "",
        "elevenlabs_api_key": "",
        # ElevenLabs voice: preset IDs below, or your Instant Voice Clone / any voice ID from ElevenLabs → Voices.
        "elevenlabs_voice_id": "EXAVITQu4vr4xnSDxMaL",   # default: Bella
        "deepl_api_key": "",
        "kick_channel": "",
        # Kick Pusher (changes occasionally — override in config.json if chat breaks)
        "kick_pusher_key": "32cbd69e4b950bf97679",
        "kick_pusher_cluster": "us2",
        # If Kick API is unreachable, set numeric id manually (from channel page / API)
        "kick_chatroom_id": None,
        # Only subscribe chatrooms.{id}.v2 by default (duplicates if legacy channels also enabled).
        "kick_chat_subscribe_legacy_channels": False,
        # True = only Windows default input/output (ignore Mic/Output dropdown + smart_audio_routing).
        # Default True so clients only set devices in Windows Sound — no dashboard picker required.
        "client_simple_defaults": True,
        # True = auto-pick better mic/output when Windows default is capture card / digital / VB-Cable.
        # False = only use dashboard-selected indices, or plain Windows default when null (recommended for clients).
        "smart_audio_routing": False,
        "mic_device_index": None,                          # None + smart_audio_routing False = Windows default input only
        "output_device_index": None,                       # None + smart_audio_routing False = Windows default output only
        # Stable routing: match PortAudio device *name* (substring OK). When set (non-empty), overrides index for that role.
        "mic_device_name": "",
        "output_device_name": "",                          # e.g. "CABLE Input" — ElevenLabs EN TTS into VB-Cable A for OBS
        "streamer_monitoring_device": "",                  # e.g. headphones — duplicate TTS playback for the streamer
        # One-PC Discord collab: partner uses normal Discord; you route Discord output → VB-Cable capture here.
        "discord_collab_mode": False,
        # Capture device index (e.g. CABLE Output) — Discord Playback must be set to that cable's Input.
        "discord_collab_loopback_device_index": None,
        "discord_collab_loopback_device_name": "",
        # English TTS playback index (e.g. CABLE Input) — Discord Mic selects that cable's Output.
        "discord_collab_uplink_output_index": None,
        "discord_collab_uplink_output_name": "",
        # Spanish TTS for your ears (e.g. headphones). null = same routing as normal TTS (not recommended in collab).
        "discord_collab_listen_output_index": None,
        "discord_collab_listen_device_name": "",
        # RMS gate for loopback line (often hotter than a mic); tune if segments never flush.
        "discord_collab_silence_rms": 800.0,
        "vad_silence_seconds": 0.95,                      # seconds of silence before flush (tune 0.7–1.4)
        "max_segment_seconds": 45,                        # hard cap: split long speech to limit Whisper latency
        "sample_rate": 16000,
        "chunk_seconds": 0.5,
        # Extra phrases (≥4 chars) stripped from STT before translate (TV/youtube crawls). Extend via config.
        "transcript_ignore_substrings": [],
        "whisper_model": "whisper-1",
        "translation_engine": "deepl",                     # "deepl" or "google"
        # DeepL/Google read timeout (seconds); slow networks need 25–45
        "translation_http_timeout": 35,
        "tts_stability": 0.5,
        "tts_similarity_boost": 0.75,
        "overlay_max_messages": 8,
        # Legacy: overlay_message_ttl — use overlay_voice_ttl / overlay_chat_ttl instead
        "overlay_message_ttl": 12,
        "overlay_voice_ttl": 22,                           # seconds — voice subtitle bar visible
        "overlay_chat_ttl": 20,                            # seconds — chat bubbles visible
        "kick_emote_image_base": "https://files.kick.com/emotes/{id}/fullsize",
        # Rough USD estimates (edit to match your OpenAI / DeepL / ElevenLabs billing)
        "cost_whisper_per_minute_usd": 0.006,
        "cost_deepl_per_million_chars_usd": 25.0,
        "cost_elevenlabs_per_1k_chars_usd": 0.30,
        "ui_language": "en",                               # "en" | "es" — dashboard labels
        "flask_port": 5000,
        "debug": False,
        # ── Kick official API (OAuth 2.1 + PKCE) — optional; see README ──
        "kick_oauth_enabled": False,
        "kick_client_id": "",
        "kick_client_secret": "",
        "kick_redirect_uri": "http://localhost:5000/kick/oauth/callback",
        "kick_oauth_scopes": "chat:write channel:read user:read",
        # Post English translation into Kick chat as bot (can spam — default off)
        "kick_post_translated_to_chat": False,
        "kick_post_chat_prefix": "[EN] ",
        "google_translate_api_key": "",
        # MVP zip: start Kick overlay pipeline when app launches (voice still manual — mic consent)
        "auto_start_chat_reader": True,
        # Off by default: client turns Voice on from dashboard after choosing Mic/Output and Save.
        "auto_start_voice_translation": False,
        # When True: do not broadcast Spanish source transcript to Socket.IO (dashboard + OBS overlays
        # show English only). Acoustic Spanish + OBS mix still require Wave/OBS routing — see /api/diagnostics notes.
        "voice_public_english_only": False,
        # Audio mode: "auto" (default) disables mic/playback only when no local audio backend/devices
        # exist (e.g. AWS/headless). "off" forces server mode even on a PC. "on" forces audio on.
        # Voice translation physically needs local mic + speakers, so on a cloud server it stays off.
        "audio_mode": "auto",
        # Bind host for Flask. 127.0.0.1 = localhost only. 0.0.0.0 = reachable on LAN / cloud
        # (put it behind a firewall / security group + reverse proxy; the dev server is not for public prod).
        "flask_host": "0.0.0.0",
    }
    user: dict = {}
    if CONFIG_PATH.exists():
        with open(CONFIG_PATH, "r") as f:
            user = json.load(f)
        defaults.update(user)
    else:
        with open(CONFIG_PATH, "w") as f:
            json.dump(defaults, f, indent=2)
        log.warning(
            "config.json not found — created with default keys. Edit %s and add API keys + kick_channel.",
            CONFIG_PATH,
        )
    # Back-compat: old overlay_message_ttl applies if new keys absent in user file
    if user:
        if "overlay_voice_ttl" not in user and "overlay_message_ttl" in user:
            try:
                defaults["overlay_voice_ttl"] = int(user["overlay_message_ttl"])
            except (TypeError, ValueError):
                pass
        if "overlay_chat_ttl" not in user and "overlay_message_ttl" in user:
            try:
                defaults["overlay_chat_ttl"] = int(user["overlay_message_ttl"])
            except (TypeError, ValueError):
                pass
    defaults["smart_audio_routing"] = _cfg_bool(defaults.get("smart_audio_routing"), False)
    defaults["client_simple_defaults"] = _cfg_bool(defaults.get("client_simple_defaults"), True)
    defaults["voice_public_english_only"] = _cfg_bool(defaults.get("voice_public_english_only"), False)
    # Strip pasted API secrets (WhatsApp / email often adds trailing spaces or newlines).
    for _api_k in (
        "openai_api_key",
        "elevenlabs_api_key",
        "deepl_api_key",
        "google_translate_api_key",
        "kick_client_secret",
    ):
        v = defaults.get(_api_k)
        if isinstance(v, str):
            defaults[_api_k] = v.strip()
    _vid = defaults.get("elevenlabs_voice_id")
    if isinstance(_vid, str):
        defaults["elevenlabs_voice_id"] = _vid.strip()
    for _dn_k in (
        "mic_device_name",
        "output_device_name",
        "streamer_monitoring_device",
        "discord_collab_loopback_device_name",
        "discord_collab_uplink_output_name",
        "discord_collab_listen_device_name",
    ):
        v = defaults.get(_dn_k)
        if isinstance(v, str):
            defaults[_dn_k] = v.strip()
    return defaults


cfg = load_config()


def _probe_audio_devices_present() -> bool:
    """True if the audio backend imported AND at least one in/out device exists."""
    if not AUDIO_IMPORT_OK:
        return False
    try:
        devices = sd.query_devices()
    except Exception:
        return False
    for d in devices:
        if int(d.get("max_input_channels") or 0) > 0 or int(d.get("max_output_channels") or 0) > 0:
            return True
    return False


def _compute_audio_available() -> bool:
    """Resolve audio_mode (auto/on/off) against the real backend state."""
    mode = str(cfg.get("audio_mode") or "auto").strip().lower()
    if mode in ("off", "false", "server", "headless", "0", "no"):
        return False
    if mode in ("on", "true", "force", "1", "yes"):
        return AUDIO_IMPORT_OK
    return _probe_audio_devices_present()


AUDIO_AVAILABLE = _compute_audio_available()
if not AUDIO_AVAILABLE:
    _reason = (
        f"sounddevice import failed: {_AUDIO_IMPORT_ERROR}"
        if not AUDIO_IMPORT_OK
        else "no local input/output devices detected (or audio_mode=off)"
    )
    log.warning(
        "AUDIO DISABLED (server/headless mode) — %s. Dashboard, Kick chat → overlay, and "
        "translation APIs work; mic capture + TTS playback are turned off on this host. "
        "Run on the streamer's PC for voice translation.",
        _reason,
    )


def audio_available() -> bool:
    return AUDIO_AVAILABLE


def _norm_device_name(s: str) -> str:
    return re.sub(r"\s+", " ", (s or "").strip()).lower()


def get_device_index_by_name(device_name: str | None, is_input: bool) -> int | None:
    """
    Resolve a PortAudio device index from a full or partial Windows device name.
    Exact name match wins; otherwise unique/longest substring match among eligible devices.
    Returns None if empty, not found, or the device has no input/output channels as requested.
    """
    if not AUDIO_AVAILABLE:
        return None
    needle = _norm_device_name(str(device_name) if device_name is not None else "")
    if not needle:
        return None
    try:
        devices = sd.query_devices()
    except Exception as exc:
        log.warning("get_device_index_by_name: could not query devices: %s", exc)
        return None
    ch_key = "max_input_channels" if is_input else "max_output_channels"
    exact: list[int] = []
    partial: list[tuple[int, str]] = []
    for i, d in enumerate(devices):
        name = str(d.get("name") or "")
        nl = _norm_device_name(name)
        ch = int(d.get(ch_key) or 0)
        if ch < 1:
            continue
        if nl == needle:
            exact.append(i)
        elif needle in nl:
            partial.append((i, name))
    if len(exact) == 1:
        return exact[0]
    if len(exact) > 1:
        log.warning(
            "get_device_index_by_name(%r, is_input=%s): multiple exact matches %s — using %s",
            device_name,
            is_input,
            exact,
            exact[0],
        )
        return exact[0]
    if not partial:
        log.info(
            "get_device_index_by_name(%r, is_input=%s): no matching device (substring search)",
            device_name,
            is_input,
        )
        return None
    # Prefer longest device string = most specific when the needle is short (e.g. "cable").
    partial.sort(key=lambda t: (-len(t[1]), t[0]))
    chosen_i, chosen_name = partial[0]
    if len(partial) > 1:
        log.warning(
            "get_device_index_by_name(%r, is_input=%s): %d substring matches — using index %s → %r",
            device_name,
            is_input,
            len(partial),
            chosen_i,
            chosen_name,
        )
    return chosen_i


def _resolve_discord_loopback_index() -> int | None:
    n = (cfg.get("discord_collab_loopback_device_name") or "").strip()
    if n:
        idx = get_device_index_by_name(n, True)
        if idx is not None:
            return idx
        log.warning(
            "discord_collab_loopback_device_name %r not found — falling back to discord_collab_loopback_device_index",
            n,
        )
    return _cfg_int_or_none(cfg.get("discord_collab_loopback_device_index"))


def _resolve_discord_uplink_index() -> int | None:
    n = (cfg.get("discord_collab_uplink_output_name") or "").strip()
    if n:
        idx = get_device_index_by_name(n, False)
        if idx is not None:
            return idx
        log.warning(
            "discord_collab_uplink_output_name %r not found — falling back to discord_collab_uplink_output_index",
            n,
        )
    return _cfg_int_or_none(cfg.get("discord_collab_uplink_output_index"))


def _resolve_discord_listen_index() -> int | None:
    n = (cfg.get("discord_collab_listen_device_name") or "").strip()
    if n:
        idx = get_device_index_by_name(n, False)
        if idx is not None:
            return idx
        log.warning(
            "discord_collab_listen_device_name %r not found — falling back to discord_collab_listen_output_index",
            n,
        )
    return _cfg_int_or_none(cfg.get("discord_collab_listen_output_index"))


def _resolve_monitor_output_index() -> int | None:
    """Headphones / streamer monitor — second TTS sink (optional)."""
    n = (cfg.get("streamer_monitoring_device") or "").strip()
    if not n:
        return None
    idx = get_device_index_by_name(n, False)
    if idx is None:
        log.warning(
            "streamer_monitoring_device %r not found — skipping headphone mirror of TTS",
            n,
        )
    return idx


def _resolved_audio_routing_snapshot() -> dict:
    """
    JSON-safe snapshot of how PortAudio devices resolve from config (names + indices).
    Used by /api/diagnostics and startup logs — no secrets.
    """
    snap: dict = {
        "client_simple_defaults": _cfg_bool(cfg.get("client_simple_defaults"), True),
        "smart_audio_routing": _cfg_bool(cfg.get("smart_audio_routing"), False),
        "config": {
            "mic_device_name": (cfg.get("mic_device_name") or "").strip(),
            "mic_device_index": cfg.get("mic_device_index"),
            "output_device_name": (cfg.get("output_device_name") or "").strip(),
            "output_device_index": cfg.get("output_device_index"),
            "streamer_monitoring_device": (cfg.get("streamer_monitoring_device") or "").strip(),
            "discord_collab_mode": _cfg_bool(cfg.get("discord_collab_mode"), False),
            "discord_collab_loopback_device_name": (cfg.get("discord_collab_loopback_device_name") or "").strip(),
            "discord_collab_loopback_device_index": cfg.get("discord_collab_loopback_device_index"),
            "discord_collab_uplink_output_name": (cfg.get("discord_collab_uplink_output_name") or "").strip(),
            "discord_collab_uplink_output_index": cfg.get("discord_collab_uplink_output_index"),
            "discord_collab_listen_device_name": (cfg.get("discord_collab_listen_device_name") or "").strip(),
            "discord_collab_listen_output_index": cfg.get("discord_collab_listen_output_index"),
        },
        "resolved": {},
        "windows_defaults": {},
        "audio_available": AUDIO_AVAILABLE,
        "audio_mode": str(cfg.get("audio_mode") or "auto"),
    }
    if not AUDIO_AVAILABLE:
        snap["note"] = (
            "Audio disabled on this host (headless/server or audio_mode=off). "
            "Mic capture and TTS playback are unavailable here; run on the streamer's PC for voice."
        )
        return snap
    try:
        devices = sd.query_devices()
        di_raw, dout_raw = sd.default.device
        di = int(di_raw) if di_raw is not None else None
        dout = int(dout_raw) if dout_raw is not None else None
        if di is not None and 0 <= di < len(devices):
            snap["windows_defaults"]["input_index"] = di
            snap["windows_defaults"]["input_name"] = devices[di].get("name")
        if dout is not None and 0 <= dout < len(devices):
            snap["windows_defaults"]["output_index"] = dout
            snap["windows_defaults"]["output_name"] = devices[dout].get("name")
    except Exception as exc:
        snap["windows_defaults"]["error"] = str(exc)

    def _safe_dev(i: int | None, is_in: bool) -> dict | None:
        if i is None:
            return None
        try:
            devices = sd.query_devices()
            d = devices[int(i)]
            ch = int(d.get("max_input_channels" if is_in else "max_output_channels") or 0)
            return {"index": int(i), "name": d.get("name"), "channels_ok": ch >= 1}
        except Exception as exc:
            return {"index": i, "name": None, "error": str(exc)}

    # Mic (same rules as audio_capture_loop when not client_simple_defaults)
    if not _cfg_bool(cfg.get("client_simple_defaults"), True):
        mic_name = (cfg.get("mic_device_name") or "").strip()
        mic_idx: int | None = None
        if mic_name:
            mic_idx = get_device_index_by_name(mic_name, True)
        if mic_idx is None:
            mic_idx = _cfg_int_or_none(cfg.get("mic_device_index"))
        if mic_idx is None:
            mic_idx = _pick_preferred_mic_device_index()
        if mic_idx is None:
            try:
                mic_idx = int(sd.default.device[0])
            except Exception:
                mic_idx = None
        snap["resolved"]["mic_capture"] = _safe_dev(mic_idx, True)
    else:
        try:
            mic_idx = int(sd.default.device[0])
            snap["resolved"]["mic_capture"] = _safe_dev(mic_idx, True)
            snap["resolved"]["mic_capture"]["note"] = "client_simple_defaults: Windows default input"
        except Exception:
            snap["resolved"]["mic_capture"] = None

    out_idx = _resolve_playback_device()
    snap["resolved"]["tts_primary_output"] = _safe_dev(out_idx, False)
    mon_idx = _resolve_monitor_output_index()
    snap["resolved"]["tts_monitor_output"] = _safe_dev(mon_idx, False)

    if _cfg_bool(cfg.get("discord_collab_mode"), False):
        snap["resolved"]["discord_loopback_capture"] = _safe_dev(_resolve_discord_loopback_index(), True)
        snap["resolved"]["discord_uplink_playback"] = _safe_dev(_resolve_discord_uplink_index(), False)
        snap["resolved"]["discord_listen_playback"] = _safe_dev(_resolve_discord_listen_index(), False)
    return snap


def log_resolved_audio_routing(context: str) -> None:
    """Log resolved device names/indices for client support tickets."""
    try:
        snap = _resolved_audio_routing_snapshot()
        log.info("── Resolved audio routing (%s) ──", context)
        log.info("%s", json.dumps(snap, indent=2, default=str))
        log.info("── end resolved audio routing (%s) ──", context)
    except Exception as exc:
        log.warning("log_resolved_audio_routing failed: %s", exc)


def _elevenlabs_api_key_stripped() -> str:
    """ElevenLabs key with whitespace trimmed (paste from chat/email often adds CRLF)."""
    return (cfg.get("elevenlabs_api_key") or "").strip()


# ─────────────────────────────────────────────
# Flask + SocketIO
# ─────────────────────────────────────────────
app = Flask(__name__, template_folder=str(RESOURCE_ROOT / "templates"))
app.config["SECRET_KEY"] = "streamtranslate-secret"
socketio = SocketIO(app, cors_allowed_origins="*", async_mode="threading")

# ─────────────────────────────────────────────
# Global state
# ─────────────────────────────────────────────
class AppState:
    translation_active = False
    chat_active = False
    audio_thread: threading.Thread = None
    discord_collab_thread: threading.Thread = None
    chat_thread: threading.Thread = None
    audio_queue: queue.Queue = queue.Queue()
    discord_collab_queue: queue.Queue = queue.Queue()
    # Debug: mic signal strength while voice mode is on (updated from capture thread).
    voice_session_started_at: float | None = None
    voice_peak_rms: float = 0.0
    chat_messages: list = []          # latest translated chat lines
    last_transcript: str = ""
    last_translation: str = ""
    # Rolling voice pipeline timings (main mic path) for /api/diagnostics — max 30 segments.
    pipeline_breakdown_history: list = []
    stats = {
        "transcriptions": 0,
        "translations": 0,
        "tts_calls": 0,
        "chat_messages_processed": 0,
        "avg_latency_ms": 0,
        "_latencies": [],
        "usage": {
            "whisper_seconds": 0.0,
            "deepl_chars": 0,
            "elevenlabs_chars": 0,
            "session_est_usd": 0.0,
            "today_est_usd": 0.0,
        },
    }

state = AppState()

_last_logged_session_est = 0.0
_usage_daily_lock = threading.Lock()

# Only one sd.play at a time — overlapping TTS from parallel pipeline threads breaks PortAudio on Windows.
_audio_playback_lock = threading.Lock()
# One STT→translate→TTS chain at a time — avoids parallel Whisper overload and huge backlog latency.
_voice_pipeline_lock = threading.Lock()
# Second chain for Discord loopback (EN→ES) so uplink/downlink can overlap.
_voice_pipeline_lock_discord = threading.Lock()

# Burned-in TV / upload subtitles — remove from STT text so mixed segments keep real speech.
_WATERMARK_STRIP_RES = (
    re.compile(
        r"subt[íi]tulos?\s+realizados?\s+por\s+la\s+comunidad\s+de\s+amara\.org",
        re.I,
    ),
    re.compile(
        r"subt[íi]tulos?\s+realizados?\s+por\s+la\s+comunidad",
        re.I,
    ),
    re.compile(r"subt[íi]tulos?\s+realizados?\s+por", re.I),
    re.compile(r"\bamara\.org\b", re.I),
)


def _clean_transcript_for_pipeline(raw: str) -> str:
    """
    Strip known watermark phrases from Whisper output. Pure-watermark → empty string.
    Mixed lines (speech + Amara crawl) keep the speech part for translate/TTS.
    """
    t = str(raw)
    for rx in _WATERMARK_STRIP_RES:
        t = rx.sub(" ", t)
    extra = cfg.get("transcript_ignore_substrings")
    if isinstance(extra, list):
        for item in extra:
            s = str(item).strip()
            if len(s) >= 4:
                t = re.sub(re.escape(s), " ", t, flags=re.I)
    t = re.sub(r"[ \t\xa0]+", " ", t)
    t = re.sub(r"\s*\n\s*", " ", t).strip(" ,.;—-–:")
    return t

# Kick chat emotes: [emote:id:name]
_EMOTE_BRACKET_RE = re.compile(r"\[emote:(\d+):([^\]]+)\]", re.I)


def _usage_dict() -> dict:
    u = state.stats.setdefault(
        "usage",
        {
            "whisper_seconds": 0.0,
            "deepl_chars": 0,
            "elevenlabs_chars": 0,
            "session_est_usd": 0.0,
            "today_est_usd": 0.0,
        },
    )
    u.setdefault("today_est_usd", 0.0)
    return u


def _usage_refresh_today_from_file() -> None:
    u = _usage_dict()
    day = time.strftime("%Y-%m-%d")
    tot = 0.0
    if USAGE_DAILY_PATH.exists():
        try:
            with open(USAGE_DAILY_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
            tot = float(data.get("days", {}).get(day, {}).get("est_usd", 0) or 0)
        except Exception as exc:
            log.debug("usage_daily read: %s", exc)
            tot = 0.0
    u["today_est_usd"] = round(tot, 4)


def _usage_flush_session_delta() -> None:
    global _last_logged_session_est
    u = _usage_dict()
    cur = float(u.get("session_est_usd", 0) or 0)
    prev = _last_logged_session_est
    if cur + 1e-12 < prev:
        _last_logged_session_est = cur
        _usage_refresh_today_from_file()
        return
    delta = cur - prev
    if delta <= 1e-12:
        _usage_refresh_today_from_file()
        return
    _last_logged_session_est = cur
    day = time.strftime("%Y-%m-%d")
    new_tot: float | None = None
    with _usage_daily_lock:
        data: dict = {"days": {}}
        if USAGE_DAILY_PATH.exists():
            try:
                with open(USAGE_DAILY_PATH, "r", encoding="utf-8") as f:
                    data = json.load(f)
            except Exception:
                data = {"days": {}}
        days = data.setdefault("days", {})
        rec = days.setdefault(day, {"est_usd": 0.0})
        rec["est_usd"] = round(float(rec.get("est_usd", 0) or 0) + delta, 4)
        new_tot = float(rec["est_usd"])
        try:
            with open(USAGE_DAILY_PATH, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)
        except Exception as exc:
            log.warning("Could not write %s: %s", USAGE_DAILY_PATH, exc)
            new_tot = None
    if new_tot is not None:
        u["today_est_usd"] = round(new_tot, 4)
    else:
        _usage_refresh_today_from_file()


def _usage_recompute_est() -> None:
    """Rough session spend from configurable rates (edit config.json to match your bills)."""
    u = _usage_dict()
    wm = float(u.get("whisper_seconds", 0) or 0) / 60.0
    dc = float(u.get("deepl_chars", 0) or 0)
    ec = float(u.get("elevenlabs_chars", 0) or 0)
    est = (
        wm * float(cfg.get("cost_whisper_per_minute_usd", 0.006))
        + (dc / 1_000_000.0) * float(cfg.get("cost_deepl_per_million_chars_usd", 25.0))
        + (ec / 1000.0) * float(cfg.get("cost_elevenlabs_per_1k_chars_usd", 0.30))
    )
    u["session_est_usd"] = round(est, 4)
    _usage_flush_session_delta()


def _usage_track_whisper(seconds: float) -> None:
    u = _usage_dict()
    u["whisper_seconds"] = round(float(u.get("whisper_seconds", 0)) + seconds, 3)
    _usage_recompute_est()


def _usage_track_deepl(chars: int) -> None:
    u = _usage_dict()
    u["deepl_chars"] = int(u.get("deepl_chars", 0)) + int(chars)
    _usage_recompute_est()


def _usage_track_eleven(chars: int) -> None:
    u = _usage_dict()
    u["elevenlabs_chars"] = int(u.get("elevenlabs_chars", 0)) + int(chars)
    _usage_recompute_est()


def _detect_lan_ipv4() -> str | None:
    """Best-effort LAN IPv4 for dashboard URLs (UDP connect trick; no traffic sent)."""
    try:
        s = py_socket.socket(py_socket.AF_INET, py_socket.SOCK_DGRAM)
        try:
            s.settimeout(0.25)
            s.connect(("8.8.8.8", 80))
            ip = s.getsockname()[0]
        finally:
            s.close()
        if ip and not str(ip).startswith("127."):
            return str(ip)
    except Exception:
        pass
    return None


_usage_refresh_today_from_file()


def _protect_kick_emotes(text: str) -> tuple[str, list[str]]:
    """Replace [emote:id:name] with placeholders so translators don't rewrite tags."""
    tokens: list[str] = []

    def repl(_m: re.Match) -> str:
        tokens.append(_m.group(0))
        return f"<<<{len(tokens) - 1}>>>"

    return _EMOTE_BRACKET_RE.sub(repl, text), tokens


def _restore_kick_emotes(text: str, tokens: list[str]) -> str:
    out = text
    for i, tok in enumerate(tokens):
        out = out.replace(f"<<<{i}>>>", tok)
    return out


def _overlay_chat_has_letters(text: str) -> bool:
    """True if chat has translatable letters (skip emote-only, emoji-only, URL-only — saves DeepL/API)."""
    plain = _EMOTE_BRACKET_RE.sub(" ", text)
    plain = re.sub(r"https?://\S+", " ", plain, flags=re.I)
    plain = plain.replace("@", " ")
    return any(c.isalpha() for c in plain)


def _looks_mostly_english(plain: str) -> bool:
    """Heuristic: English chat lines → translate to ES for overlay; else ES→EN."""
    plain = plain.strip()
    if not plain:
        return False
    lower = f" {plain.lower()} "
    if sum(1 for c in plain if c in "áéíóúñ¿¡ÁÉÍÓÚÑ") >= 2:
        return False
    en_markers = (
        " the ", " is ", " are ", " what ", " how ", " why ", " you ", " this ", " that ",
        " chat ", " lol ", " okay ", " thanks ", " yes ", " no ",
    )
    if any(m in lower for m in en_markers):
        return True
    letters = [c for c in plain if c.isalpha()]
    return len(letters) >= 6 and all(ord(c) < 128 for c in plain)


def translate_chat_for_overlay(raw: str) -> str:
    """
    Bidirectional chat for overlay: Spanish → EN-US, English → ES.
    Preserves Kick [emote:id:name] tokens for the overlay renderer.
    """
    raw = raw.strip()
    if not raw:
        return ""
    if not _overlay_chat_has_letters(raw):
        return raw
    protected, emote_toks = _protect_kick_emotes(raw)
    plain_for_detect = _EMOTE_BRACKET_RE.sub(" ", raw)
    plain_for_detect = " ".join(plain_for_detect.split())
    if not plain_for_detect.strip():
        return raw

    engine = cfg.get("translation_engine", "deepl").lower()
    try:
        if _looks_mostly_english(plain_for_detect):
            if engine == "google":
                out = _translate_google_direction(protected, "en", "es")
            else:
                out = _translate_deepl_direction(protected, "EN", "ES")
        else:
            if engine == "google":
                out = _translate_google_direction(protected, "es", "en")
            else:
                out = _translate_deepl_direction(protected, "ES", "EN-US")
        # Bill characters sent to the translator (emotes shortened to placeholders — not full bracket tags).
        _usage_track_deepl(len(protected))
        return _restore_kick_emotes(out, emote_toks)
    except Exception:
        raise


# ─────────────────────────────────────────────
# ── SPEECH-TO-TEXT (OpenAI Whisper API) ──────
# ─────────────────────────────────────────────

def transcribe_audio(
    audio_data: np.ndarray,
    sample_rate: int,
    *,
    whisper_language: str | None = "es",
) -> str:
    """Send audio buffer to OpenAI Whisper. Default Spanish; use whisper_language='en' for Discord loopback."""
    client = openai.OpenAI(api_key=cfg["openai_api_key"])

    # Write to a temp WAV file (Whisper API requires a file)
    with tempfile.NamedTemporaryFile(suffix=".wav", delete=False) as tmp:
        sf.write(tmp.name, audio_data, sample_rate)
        tmp_path = tmp.name

    try:
        with open(tmp_path, "rb") as audio_file:
            kwargs: dict = {
                "model": cfg["whisper_model"],
                "file": audio_file,
                "response_format": "text",
            }
            if whisper_language:
                kwargs["language"] = whisper_language
            response = client.audio.transcriptions.create(**kwargs)
        txt = response.strip()
        _usage_track_whisper(float(len(audio_data)) / float(sample_rate))
        return txt
    finally:
        os.unlink(tmp_path)


def transcribe_audio_file(
    audio_bytes: bytes,
    filename: str = "audio.webm",
    *,
    whisper_language: str | None = "es",
) -> str:
    """Transcribe an already-encoded audio blob (e.g. browser MediaRecorder webm/ogg/mp3).

    Sends the bytes straight to OpenAI Whisper, which accepts webm/ogg/mp3/wav/m4a.
    This path needs NO local audio stack (sounddevice/soundfile), so it works on a
    headless server (AWS) where the audio comes from the user's browser.
    """
    if not audio_bytes:
        return ""
    client = openai.OpenAI(api_key=cfg["openai_api_key"])
    safe_name = (filename or "audio.webm").strip() or "audio.webm"
    kwargs: dict = {
        "model": cfg["whisper_model"],
        "file": (safe_name, audio_bytes),
        "response_format": "text",
    }
    if whisper_language:
        kwargs["language"] = whisper_language
    response = client.audio.transcriptions.create(**kwargs)
    return str(response).strip()


# ─────────────────────────────────────────────
# ── TRANSLATION ───────────────────────────────
# ─────────────────────────────────────────────

def translate_text(text: str) -> str:
    """Translate Spanish text to English using DeepL or Google Cloud."""
    if not text.strip():
        return ""

    engine = cfg.get("translation_engine", "deepl").lower()

    if engine == "deepl":
        out = _translate_deepl(text)
        _usage_track_deepl(len(text))
        return out
    elif engine == "google":
        out = _translate_google(text)
        _usage_track_deepl(len(text))
        return out
    else:
        log.warning("Unknown translation engine '%s', using DeepL", engine)
        out = _translate_deepl(text)
        _usage_track_deepl(len(text))
        return out


def translate_text_en_to_es(text: str) -> str:
    """Translate English → Spanish (Discord collab return path)."""
    if not text.strip():
        return ""
    engine = cfg.get("translation_engine", "deepl").lower()
    if engine == "google":
        out = _translate_google_direction(text, "en", "es")
    elif engine == "deepl":
        out = _translate_deepl_direction(text, "EN", "ES")
    else:
        log.warning("Unknown translation engine '%s', using DeepL", engine)
        out = _translate_deepl_direction(text, "EN", "ES")
    _usage_track_deepl(len(text))
    return out


def _translation_http_timeout() -> tuple[float, float]:
    """(connect seconds, read seconds) for translation HTTP clients."""
    read_s = float(cfg.get("translation_http_timeout", 35) or 35)
    read_s = max(10.0, min(read_s, 120.0))
    return (10.0, read_s)


def _translate_deepl(text: str) -> str:
    """DeepL translation (free or pro tier). Retries on slow networks / read timeouts."""
    api_key = cfg["deepl_api_key"]
    # Free tier uses api-free.deepl.com, Pro uses api.deepl.com
    base_url = (
        "https://api-free.deepl.com/v2/translate"
        if api_key.endswith(":fx")
        else "https://api.deepl.com/v2/translate"
    )
    timeout = _translation_http_timeout()
    last_exc: Exception | None = None
    for attempt in range(1, 4):
        try:
            resp = requests.post(
                base_url,
                headers={"Authorization": f"DeepL-Auth-Key {api_key}"},
                data={"text": text, "source_lang": "ES", "target_lang": "EN-US"},
                timeout=timeout,
            )
            resp.raise_for_status()
            return resp.json()["translations"][0]["text"]
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as exc:
            last_exc = exc
            log.warning(
                "DeepL request failed (%s), attempt %d/3 — %s",
                type(exc).__name__,
                attempt,
                exc,
            )
            if attempt < 3:
                time.sleep(0.6 * attempt)
    assert last_exc is not None
    raise last_exc


def _translate_google(text: str) -> str:
    """Google Cloud Translation (REST API v2). Retries on timeouts."""
    api_key = cfg.get("google_translate_api_key", "")
    timeout = _translation_http_timeout()
    last_exc: Exception | None = None
    for attempt in range(1, 4):
        try:
            resp = requests.post(
                "https://translation.googleapis.com/language/translate/v2",
                params={"key": api_key},
                json={"q": text, "source": "es", "target": "en", "format": "text"},
                timeout=timeout,
            )
            resp.raise_for_status()
            return resp.json()["data"]["translations"][0]["translatedText"]
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as exc:
            last_exc = exc
            log.warning(
                "Google Translate request failed (%s), attempt %d/3 — %s",
                type(exc).__name__,
                attempt,
                exc,
            )
            if attempt < 3:
                time.sleep(0.6 * attempt)
    assert last_exc is not None
    raise last_exc


def _translate_deepl_direction(text: str, source_lang: str, target_lang: str) -> str:
    """DeepL with explicit source/target (Kick chat: EN↔ES/EN-US)."""
    api_key = cfg["deepl_api_key"]
    base_url = (
        "https://api-free.deepl.com/v2/translate"
        if api_key.endswith(":fx")
        else "https://api.deepl.com/v2/translate"
    )
    timeout = _translation_http_timeout()
    last_exc: Exception | None = None
    for attempt in range(1, 4):
        try:
            resp = requests.post(
                base_url,
                headers={"Authorization": f"DeepL-Auth-Key {api_key}"},
                data={"text": text, "source_lang": source_lang, "target_lang": target_lang},
                timeout=timeout,
            )
            resp.raise_for_status()
            return resp.json()["translations"][0]["text"]
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as exc:
            last_exc = exc
            log.warning(
                "DeepL (chat) failed (%s), attempt %d/3 — %s",
                type(exc).__name__,
                attempt,
                exc,
            )
            if attempt < 3:
                time.sleep(0.6 * attempt)
    assert last_exc is not None
    raise last_exc


def _translate_google_direction(text: str, source: str, target: str) -> str:
    """Google Translate with explicit source/target (chat bidirectional)."""
    api_key = cfg.get("google_translate_api_key", "")
    timeout = _translation_http_timeout()
    last_exc: Exception | None = None
    for attempt in range(1, 4):
        try:
            resp = requests.post(
                "https://translation.googleapis.com/language/translate/v2",
                params={"key": api_key},
                json={"q": text, "source": source, "target": target, "format": "text"},
                timeout=timeout,
            )
            resp.raise_for_status()
            return resp.json()["data"]["translations"][0]["translatedText"]
        except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as exc:
            last_exc = exc
            log.warning(
                "Google (chat) failed (%s), attempt %d/3 — %s",
                type(exc).__name__,
                attempt,
                exc,
            )
            if attempt < 3:
                time.sleep(0.6 * attempt)
    assert last_exc is not None
    raise last_exc


# ─────────────────────────────────────────────
# ── TEXT-TO-SPEECH (ElevenLabs) ──────────────
# ─────────────────────────────────────────────

def text_to_speech(text: str) -> bytes | None:
    """Convert English text to MP3 audio bytes via ElevenLabs."""
    if not text.strip():
        return None

    api_key = _elevenlabs_api_key_stripped()
    if not api_key:
        log.warning("text_to_speech: elevenlabs_api_key is empty — set it in config.json or dashboard + Save")
        return None

    voice_id = (cfg.get("elevenlabs_voice_id") or "").strip()
    if not voice_id:
        log.warning("text_to_speech: elevenlabs_voice_id is empty")
        return None
    url = f"https://api.elevenlabs.io/v1/text-to-speech/{voice_id}"

    payload = {
        "text": text,
        "model_id": "eleven_turbo_v2",          # lowest latency model
        "voice_settings": {
            "stability": cfg["tts_stability"],
            "similarity_boost": cfg["tts_similarity_boost"]
        }
    }
    headers = {
        "xi-api-key": _elevenlabs_api_key_stripped(),
        "Content-Type": "application/json",
        "Accept": "audio/mpeg"
    }

    resp = requests.post(url, json=payload, headers=headers, timeout=15)
    resp.raise_for_status()
    _usage_track_eleven(len(text))
    return resp.content


def _resolve_playback_device() -> int | None:
    """
    Valid output device index for ElevenLabs TTS (e.g. VB-Cable A **Input** / CABLE Input),
    or None = Windows default playback. Prefer output_device_name, then output_device_index.
    """
    if not AUDIO_AVAILABLE:
        return None
    if _cfg_bool(cfg.get("client_simple_defaults"), False):
        return None
    name = (cfg.get("output_device_name") or "").strip()
    if name:
        i = get_device_index_by_name(name, False)
        if i is not None:
            try:
                dev = sd.query_devices(i)
                if int(dev.get("max_output_channels") or 0) >= 1:
                    return i
            except Exception:
                pass
        log.warning(
            "output_device_name %r not found or has no output channels — falling back to output_device_index / defaults",
            name,
        )
    idx = cfg.get("output_device_index")
    if idx is None or idx == "":
        return None
    try:
        i = int(idx)
        dev = sd.query_devices(i)
        if int(dev.get("max_output_channels") or 0) < 1:
            log.warning(
                "output_device_index=%s (%r) has no output — using Windows default playback.",
                i,
                dev.get("name"),
            )
            return None
        return i
    except Exception as exc:
        log.warning(
            "output_device_index=%r invalid (%s) — using Windows default playback. "
            "Open the dashboard, pick **CABLE Input (VB-Audio)** under Output, Save, restart.",
            idx,
            exc,
        )
        return None


def _pick_preferred_output_device_index() -> int | None:
    """
    When output_device_index is unset: if Windows default playback is **Realtek Digital / S/PDIF**
    (common silent default), pick a usable sink. Prefers **VB-Cable Input**, **Salida OBS (Wave)**,
    then other Wave outputs — **not** virtual cables as “bad” (streamers often default to Cable on purpose).
    Returns None if the default already looks OK (including VB-Cable, headphones, speakers).
    """
    if not AUDIO_AVAILABLE:
        return None
    try:
        devices = sd.query_devices()
        default_out = int(sd.default.device[1])
        default_name = devices[default_out].get("name") or ""
    except Exception:
        return None

    def is_silent_default(name: str) -> bool:
        """Only endpoints that are *usually* wrong as the only PC speaker path."""
        n = (name or "").lower()
        if "digital output" in n and "realtek" in n:
            return True
        if "digital output" in n and "spdif" not in n and "hdmi" not in n:
            # Generic “Digital Output” without HDMI label — typical onboard optical.
            if "nvidia" not in n and "amd" not in n:
                return True
        if "spdif" in n or "s/pdif" in n:
            return True
        return False

    if not is_silent_default(default_name):
        return None

    scored: list[tuple[int, int]] = []
    for i, d in enumerate(devices):
        if int(d.get("max_output_channels") or 0) < 1:
            continue
        name = d.get("name") or ""
        if is_silent_default(name):
            continue
        nl = name.lower()
        score = 0
        # OBS / streaming path (same PC): Cable → OBS, or Wave “Salida OBS”.
        if "cable input" in nl and "vb-audio" in nl:
            score += 260
        elif "vb-audio" in nl and "cable" in nl and "output" not in nl:
            score += 250
        if "salida obs" in nl:
            score += 240
        if "wave" in nl:
            if "headphone" in nl:
                score += 130
            if "voice chat" in nl:
                score += 115
            if "game" in nl:
                score += 110
            if "browser" in nl:
                score += 95
            if "system" in nl:
                score += 90
        # Realtek front-panel jack — often not the main desk speakers.
        if "2nd output" in nl:
            score -= 140
        if "speaker" in nl and "room" in nl:
            score += 125
        elif "speaker" in nl and "hdmi" not in nl:
            score += 100
        elif "headphone" in nl or "headset" in nl:
            score += 40
        if (
            "realtek" in nl
            and "digital" not in nl
            and "spdif" not in nl
            and "2nd output" not in nl
            and "headphone" not in nl
            and "headset" not in nl
        ):
            score += 85
        if "line out" in nl or "line-out" in nl:
            score += 70
        if "hdmi" in nl or "nvidia" in nl or "amd high definition" in nl:
            score -= 50
        if i == default_out:
            score -= 1000
        scored.append((score, i))

    if not scored:
        return None
    scored.sort(key=lambda x: (-x[0], x[1]))
    _best_score, best_i = scored[0]
    return best_i


def _playback_device_candidates() -> list[int | None]:
    """
    Order for sd.play: explicit config output; if smart_audio_routing, optional preferred device
    when Windows default is virtual cable / digital; then Windows default index; then None.
    """
    out: list[int | None] = []
    seen: set[int | None] = set()

    def add(dev: int | None) -> None:
        if dev in seen:
            return
        seen.add(dev)
        out.append(dev)

    primary = _resolve_playback_device()
    if primary is not None:
        add(primary)
    elif not _cfg_bool(cfg.get("client_simple_defaults"), False):
        # Auto-avoid silent Digital/S/PDIF default even when smart_audio_routing is off (no dashboard flag needed).
        alt = _pick_preferred_output_device_index()
        if alt is not None:
            add(alt)

    try:
        ddef = sd.default.device[1]
        if ddef is not None:
            di = int(ddef)
            dev = sd.query_devices(di)
            if int(dev.get("max_output_channels") or 0) >= 1:
                add(di)
    except Exception:
        pass

    add(None)
    return out


def _describe_tts_output_route() -> str:
    """Human-readable line for logs — helps when TTS is silent (wrong Windows default)."""
    on = (cfg.get("output_device_name") or "").strip()
    p = _resolve_playback_device()
    if p is not None:
        try:
            nm = sd.query_devices(p)["name"]
        except Exception as exc:
            return f"pinned output index {p} (cannot read device: {exc})"
        if on and not _cfg_bool(cfg.get("client_simple_defaults"), False):
            return f"output_device_name {on!r} → index {p} → {nm!r}"
        return f"pinned output index {p} → {nm!r}"
    alt = (
        _pick_preferred_output_device_index()
        if not _cfg_bool(cfg.get("client_simple_defaults"), False)
        else None
    )
    try:
        ddef = int(sd.default.device[1])
        dn = sd.query_devices(ddef)["name"]
    except Exception:
        ddef, dn = -1, "(unknown)"
    if alt is not None:
        try:
            an = sd.query_devices(alt)["name"]
        except Exception:
            an = "(unknown)"
        return (
            f"TTS will try **{an}** (index {alt}) before silent default index {ddef} → {dn!r} "
            f"(auto — Digital/S/PDIF default avoided; pin Output on dashboard + Save to force one device)"
        )
    if _cfg_bool(cfg.get("client_simple_defaults"), False):
        return (
            f"TTS simple mode: Windows default playback index {ddef} → {dn!r} "
            f"(dashboard Mic/Output ignored — set Windows Sound speakers/mic first)"
        )
    return (
        f"TTS uses Windows default playback index {ddef} → {dn!r} "
        f"(pin Output + Save if you need a specific device)"
    )


def _play_numpy_audio(
    samples: np.ndarray,
    samplerate: int,
    *,
    playback_candidates: list[int | None] | None = None,
) -> int | None:
    """
    Play with global lock. If playback_candidates is set, try only those (then None).
    Returns the PortAudio device index used (including None when Windows default succeeded).
    """
    if not AUDIO_AVAILABLE:
        log.debug("Skipping TTS playback — audio disabled on this host.")
        return None
    last_err: Exception | None = None
    candidates = (
        playback_candidates
        if playback_candidates is not None
        else _playback_device_candidates()
    )
    preferred = candidates[0] if candidates else None
    with _audio_playback_lock:
        for dev in candidates:
            try:
                sd.play(samples, samplerate=samplerate, device=dev)
                sd.wait()
                if dev != preferred:
                    log.info(
                        "TTS played on fallback output (device=%s; preferred=%s). "
                        "Set Output in dashboard or set output_device_index to null for default.",
                        dev,
                        preferred,
                    )
                return dev
            except sd.PortAudioError as exc:
                last_err = exc
                log.warning("TTS sd.play failed (device=%s): %s", dev, exc)
        if last_err:
            raise last_err
    return None


def _play_numpy_audio_to_device(samples: np.ndarray, samplerate: int, device: int) -> None:
    """Play to a single explicit output index (used for streamer monitor duplicate)."""
    if not AUDIO_AVAILABLE:
        return None
    with _audio_playback_lock:
        sd.play(samples, samplerate=samplerate, device=int(device))
        sd.wait()


def play_audio_bytes(
    mp3_bytes: bytes,
    *,
    playback_device_index: int | None = None,
    include_streamer_monitor: bool = True,
):
    """
    Decode MP3 bytes and play through the configured output device.
    If playback_device_index is set, try that device first (Discord collab uplink / listen).
    When include_streamer_monitor and streamer_monitoring_device resolves, also plays to
    headphones after the primary path (same audio, sequential — avoids PortAudio overlap).
    """
    if not AUDIO_AVAILABLE:
        log.debug("play_audio_bytes skipped — audio disabled on this host.")
        return
    import io

    candidates: list[int | None] | None = None
    if playback_device_index is not None:
        candidates = [int(playback_device_index), None]

    def _decode() -> tuple[np.ndarray, int]:
        try:
            from pydub import AudioSegment
            segment = AudioSegment.from_mp3(io.BytesIO(mp3_bytes))
            samples = np.array(segment.get_array_of_samples(), dtype=np.float32)
            samples /= 2 ** (segment.sample_width * 8 - 1)
            if segment.channels == 2:
                samples = samples.reshape(-1, 2)
            return samples, segment.frame_rate
        except ImportError:
            with tempfile.NamedTemporaryFile(suffix=".mp3", delete=False) as tmp:
                tmp.write(mp3_bytes)
                tmp_path = tmp.name
            try:
                data, sr = sf.read(tmp_path)
                return data, int(sr)
            finally:
                os.unlink(tmp_path)

    samples, sr = _decode()
    used = _play_numpy_audio(samples, sr, playback_candidates=candidates)
    if not include_streamer_monitor:
        return
    mon = _resolve_monitor_output_index()
    if mon is None:
        return
    if playback_device_index is not None and int(mon) == int(playback_device_index):
        return
    if used is not None and int(mon) == int(used):
        return
    try:
        _play_numpy_audio_to_device(samples, sr, int(mon))
    except Exception as exc:
        log.warning("Streamer monitor playback failed (index %s): %s", mon, exc)


# ─────────────────────────────────────────────
# ── VOICE ACTIVITY DETECTION + AUDIO LOOP ────
# ─────────────────────────────────────────────

def rms(frame: np.ndarray) -> float:
    """Root Mean Square of audio frame (energy proxy)."""
    return float(np.sqrt(np.mean(frame.astype(np.float64) ** 2)))


def _pick_preferred_mic_device_index() -> int | None:
    """
    When mic_device_index is unset: if Windows default input looks like a capture card /
    loopback, pick the best remaining input (e.g. Elgato Wave Mic In) instead of whispering HDMI/game audio.
    Returns None if the default already looks OK — keeps behavior predictable for normal setups.
    """
    if not AUDIO_AVAILABLE:
        return None
    try:
        devices = sd.query_devices()
        default_in = int(sd.default.device[0])
        default_name = (devices[default_in].get("name") or "").lower()
    except Exception:
        return None

    bad_sub = (
        "game capture", "hd60", "hd60s", "hd60 x", "hd60 pro",
        "4k60 pro", "cam link", "video capture",
        "cable output", "vb-audio cable",
        "stereo mix", "what u hear", "wave out mix", "loopback",
    )

    def is_bad(name: str) -> bool:
        n = (name or "").lower()
        return any(b in n for b in bad_sub)

    if not is_bad(default_name):
        return None

    scored: list[tuple[int, int]] = []
    for i, d in enumerate(devices):
        if int(d.get("max_input_channels") or 0) < 1:
            continue
        name = d.get("name") or ""
        if is_bad(name):
            continue
        nl = name.lower()
        score = 0
        if "mic in" in nl and "wave" in nl:
            score += 120
        if "wave link microphone" in nl or "microphonefx" in nl:
            score += 100
        if "microphone" in nl:
            score += 45
        if "usb" in nl:
            score += 25
        if "headset" in nl:
            score += 20
        scored.append((score, i))

    if not scored:
        return None
    scored.sort(key=lambda x: (-x[0], x[1]))
    return scored[0][1]


def _warn_if_loopback_input(device_label: str) -> None:
    """Loopback devices capture desktop/browser audio — common cause of 'random' transcripts."""
    lower = device_label.lower()
    hints = (
        "stereo mix", "what u hear", "wave out mix", "loopback",
        "cable output", "vb-audio",
    )
    if any(h in lower for h in hints):
        log.warning(
            "Voice input may be a SYSTEM / LOOPBACK device (%s). Whisper will transcribe "
            "whatever plays on the PC (YouTube, games). Select your physical microphone in "
            "the dashboard if transcripts do not match what you say.",
            device_label,
        )
    capture_hints = (
        "game capture hd", "hd60", "hd60s", "hd60 x", "hd60 pro",
        "4k60 pro", "cam link", "video capture",
    )
    if any(h in lower for h in capture_hints):
        log.warning(
            "Voice input looks like a CAPTURE CARD / HDMI line (%s). Whisper will transcribe "
            "whatever audio comes through that device (console, game mix), not your spoken Spanish "
            "in the room. For voice translation of your speech, pick a **USB or headset mic** in "
            "the dashboard and Save.",
            device_label,
        )


def _notify_voice_capture_failed(user_message: str) -> None:
    """Stop voice mode, show a toast on the dashboard, and sync Voice UI to OFF."""
    state.translation_active = False
    try:
        socketio.emit("error", {"message": user_message})
        socketio.emit(
            "status",
            {
                "translation_active": state.translation_active,
                "chat_active": state.chat_active,
                "stats": state.stats,
            },
        )
    except Exception as exc:
        log.warning("Could not push mic error to dashboard: %s", exc)


def audio_capture_loop():
    """
    Continuously captures microphone audio, detects speech segments via VAD,
    then runs the STT → Translation → TTS pipeline for each segment.
    """
    if not AUDIO_AVAILABLE:
        log.warning("audio_capture_loop: audio disabled on this host — voice capture not started.")
        _notify_voice_capture_failed(
            "Voice translation needs a local microphone + speakers, which this host does not have "
            "(server / headless mode). Run StreamTranslate on the streamer's PC for voice."
        )
        return
    sample_rate = cfg["sample_rate"]
    chunk_size = int(sample_rate * cfg["chunk_seconds"])
    silence_threshold = 300          # RMS below this = silence (tune per mic)
    silence_needed = int(cfg["vad_silence_seconds"] / cfg["chunk_seconds"])
    try:
        max_seg_sec = float(cfg.get("max_segment_seconds", 45))
    except (TypeError, ValueError):
        max_seg_sec = 45.0
    max_seg_sec = max(8.0, min(max_seg_sec, 600.0))
    max_segment_samples = max(chunk_size, int(sample_rate * max_seg_sec))

    buffer = []
    silence_count = 0
    speaking = False

    client_simp = _cfg_bool(cfg.get("client_simple_defaults"), False)
    mic_cfg = None if client_simp else cfg.get("mic_device_index")
    mic_name_cfg = (cfg.get("mic_device_name") or "").strip() if not client_simp else ""
    mic_via_name = False
    if mic_name_cfg:
        ridx = get_device_index_by_name(mic_name_cfg, True)
        if ridx is not None:
            mic_cfg = ridx
            mic_via_name = True
        else:
            log.warning(
                "mic_device_name %r not found — falling back to mic_device_index / smart defaults",
                mic_name_cfg,
            )
    mic_fallback: int | None = None
    try:
        if mic_cfg is not None:
            dev_id = int(mic_cfg)
        else:
            if not client_simp:
                mic_fallback = _pick_preferred_mic_device_index()
            else:
                mic_fallback = None
            dev_id = mic_fallback if mic_fallback is not None else int(sd.default.device[0])
        dev_info = sd.query_devices(dev_id)
    except Exception as exc:
        log.error("Microphone device invalid: %s", exc)
        _notify_voice_capture_failed(
            "Microphone device is invalid or missing. Open the dashboard, choose another input, Save, then start Voice Translation again. "
            f"(Details: {exc})"
        )
        return

    if mic_via_name:
        dev_line = f"name {mic_name_cfg!r} → index {dev_id} → {dev_info['name']!r}"
    elif mic_cfg is not None and not client_simp:
        dev_line = f"index {dev_id} → {dev_info['name']!r}"
    elif mic_fallback is not None:
        try:
            default_id = int(sd.default.device[0])
            def_info = sd.query_devices(default_id)
            dev_line = (
                f"auto-selected index {dev_id} → {dev_info['name']!r} "
                f"(Windows default was index {default_id} → {def_info['name']!r})"
            )
        except Exception:
            dev_line = f"auto-selected index {dev_id} → {dev_info['name']!r}"
    else:
        dev_line = f"default (index {dev_id}) → {dev_info['name']!r}"

    log.info("Audio capture started. Sample rate: %d Hz, microphone: %s", sample_rate, dev_line)
    _warn_if_loopback_input(dev_line)
    max_in = int(dev_info.get("max_input_channels") or 0)
    if max_in < 1:
        log.error(
            "Device %r (index %s) has no input channels — it is not a microphone. "
            "Elgato Wave Link: do NOT pick **Game** (that is a mix/output bus). Pick **Microphone** "
            "or **Elgato Wave:3** input, Save, then start Voice Translation again.",
            dev_info.get("name"),
            dev_id,
        )
        _notify_voice_capture_failed(
            "This device has no microphone input. For Elgato Wave Link, pick **Microphone** (not **Game**), Save, then start again."
        )
        return
    # Many USB / virtual devices (e.g. Elgato Wave "Game") are stereo-only; PortAudio rejects channels=1.
    stream_channels = 2 if max_in >= 2 else 1
    if stream_channels == 2:
        log.info("Opening mic stream with 2 channels (device stereo); downmixing to mono for Whisper.")

    def callback(indata, frames, time_info, status):
        if status:
            log.debug("Audio status: %s", status)
        if indata.shape[1] > 1:
            mono = np.mean(indata.astype(np.float64), axis=1).clip(-32768, 32767).astype(np.int16)
            state.audio_queue.put(mono.reshape(-1, 1))
        else:
            state.audio_queue.put(indata.copy())

    try:
        stream = sd.InputStream(
            samplerate=sample_rate,
            channels=stream_channels,
            dtype="int16",
            blocksize=chunk_size,
            device=dev_id,
            callback=callback,
        )
    except sd.PortAudioError as exc:
        log.error(
            "Could not open microphone (PortAudio: %s). Try another device index in Settings, "
            "or pick the Elgato *Mic* input instead of *Game* if Game is a multi-channel bus.",
            exc,
        )
        low = str(exc).lower()
        ds_hint = ""
        if "directsound" in low or "9999" in low or "-2005401480" in str(exc):
            ds_hint = (
                " DirectSound failed: in the dashboard device list, try the **same headset/mic** on another line "
                "(**WASAPI** or **MME** instead of DirectSound). Close Discord or other apps using the mic, then start again."
            )
        _notify_voice_capture_failed(
            "Could not open the microphone (audio driver). Pick another input in Settings, or use Wave / USB mic instead of a busy headset driver."
            + ds_hint
        )
        return

    with stream:
        while state.translation_active:
            try:
                chunk = state.audio_queue.get(timeout=0.5)
            except queue.Empty:
                continue

            energy = rms(chunk)
            if energy > state.voice_peak_rms:
                state.voice_peak_rms = energy

            if energy > silence_threshold:
                if not speaking:
                    log.debug("Speech detected (RMS=%.0f)", energy)
                    speaking = True
                buffer.append(chunk)
                silence_count = 0
                total_samples = sum(int(x.shape[0]) for x in buffer)
                if total_samples >= max_segment_samples:
                    segment = np.concatenate(buffer).flatten().astype(np.float32) / 32768.0
                    buffer = []
                    silence_count = 0
                    log.info(
                        "Splitting long speech segment (≥ %.1f s max) — continuing capture",
                        max_seg_sec,
                    )
                    threading.Thread(
                        target=process_audio_segment,
                        args=(segment, sample_rate),
                        daemon=True,
                    ).start()
            else:
                if speaking:
                    silence_count += 1
                    buffer.append(chunk)        # include trailing silence
                    if silence_count >= silence_needed:
                        # Segment complete — process it
                        segment = np.concatenate(buffer).flatten().astype(np.float32) / 32768.0
                        buffer = []
                        silence_count = 0
                        speaking = False
                        # Run pipeline in a thread so we don't block capture
                        threading.Thread(
                            target=process_audio_segment,
                            args=(segment, sample_rate),
                            daemon=True
                        ).start()

    log.info("Audio capture stopped.")


def discord_collab_capture_loop(loopback_device_index: int):
    """
    Capture audio from a loopback device (e.g. VB-Cable Output while Discord plays to Cable Input).
    VAD segments → EN Whisper → ES translation → TTS to headphones (collab listen device).
    """
    if not AUDIO_AVAILABLE:
        log.warning("discord_collab_capture_loop: audio disabled on this host — not started.")
        return
    sample_rate = cfg["sample_rate"]
    chunk_size = int(sample_rate * cfg["chunk_seconds"])
    try:
        silence_threshold = float(cfg.get("discord_collab_silence_rms", 800.0))
    except (TypeError, ValueError):
        silence_threshold = 800.0
    silence_threshold = max(50.0, min(silence_threshold, 20000.0))
    silence_needed = int(cfg["vad_silence_seconds"] / cfg["chunk_seconds"])
    try:
        max_seg_sec = float(cfg.get("max_segment_seconds", 45))
    except (TypeError, ValueError):
        max_seg_sec = 45.0
    max_seg_sec = max(8.0, min(max_seg_sec, 600.0))
    max_segment_samples = max(chunk_size, int(sample_rate * max_seg_sec))

    buffer: list = []
    silence_count = 0
    speaking = False

    try:
        dev_id = int(loopback_device_index)
        dev_info = sd.query_devices(dev_id)
    except Exception as exc:
        log.error("discord_collab_loopback_device_index invalid: %s", exc)
        return

    max_in = int(dev_info.get("max_input_channels") or 0)
    if max_in < 1:
        log.error(
            "discord_collab_loopback_device_index %s (%r) has no input channels.",
            dev_id,
            dev_info.get("name"),
        )
        return

    log.info(
        "Discord collab capture started (%d Hz, input index %d → %r). "
        "Discord playback should target this cable's **Input**; this stream reads the cable **Output**.",
        sample_rate,
        dev_id,
        dev_info.get("name"),
    )
    stream_channels = 2 if max_in >= 2 else 1

    def callback(indata, frames, time_info, status):
        if status:
            log.debug("Discord collab audio status: %s", status)
        if indata.shape[1] > 1:
            mono = np.mean(indata.astype(np.float64), axis=1).clip(-32768, 32767).astype(np.int16)
            state.discord_collab_queue.put(mono.reshape(-1, 1))
        else:
            state.discord_collab_queue.put(indata.copy())

    try:
        stream = sd.InputStream(
            samplerate=sample_rate,
            channels=stream_channels,
            dtype="int16",
            blocksize=chunk_size,
            device=dev_id,
            callback=callback,
        )
    except sd.PortAudioError as exc:
        log.error("Could not open Discord collab loopback capture: %s", exc)
        return

    with stream:
        while state.translation_active:
            try:
                chunk = state.discord_collab_queue.get(timeout=0.5)
            except queue.Empty:
                continue

            energy = rms(chunk)
            if energy > silence_threshold:
                if not speaking:
                    log.debug("Discord collab speech (RMS=%.0f)", energy)
                    speaking = True
                buffer.append(chunk)
                silence_count = 0
                total_samples = sum(int(x.shape[0]) for x in buffer)
                if total_samples >= max_segment_samples:
                    segment = np.concatenate(buffer).flatten().astype(np.float32) / 32768.0
                    buffer = []
                    silence_count = 0
                    log.info(
                        "Discord collab: splitting long segment (≥ %.1f s)",
                        max_seg_sec,
                    )
                    threading.Thread(
                        target=process_audio_segment_discord_en_to_es,
                        args=(segment, sample_rate),
                        daemon=True,
                    ).start()
            else:
                if speaking:
                    silence_count += 1
                    buffer.append(chunk)
                    if silence_count >= silence_needed:
                        segment = np.concatenate(buffer).flatten().astype(np.float32) / 32768.0
                        buffer = []
                        silence_count = 0
                        speaking = False
                        threading.Thread(
                            target=process_audio_segment_discord_en_to_es,
                            args=(segment, sample_rate),
                            daemon=True,
                        ).start()

    log.info("Discord collab capture stopped.")


def process_audio_segment_discord_en_to_es(audio: np.ndarray, sample_rate: int):
    """Discord partner English → Spanish TTS in your headphones."""
    with _voice_pipeline_lock_discord:
        t_start = time.perf_counter()
        try:
            log.info("Transcribing Discord collab segment (%.1f s, EN)...", len(audio) / sample_rate)
            t0 = time.perf_counter()
            transcript = transcribe_audio(audio, sample_rate, whisper_language="en")
            ms_whisper = int((time.perf_counter() - t0) * 1000)
            if not transcript:
                return
            cleaned = _clean_transcript_for_pipeline(transcript)
            if not cleaned:
                log.info("Discord collab: skipping (noise only): %s", transcript[:120])
                return
            transcript = cleaned
            log.info("Discord collab (EN): %s", transcript)
            socketio.emit("transcript_discord", {"text": transcript, "direction": "en_in"})

            t1 = time.perf_counter()
            translation = translate_text_en_to_es(transcript)
            ms_translate = int((time.perf_counter() - t1) * 1000)
            if not translation:
                return
            log.info("Discord collab (ES): %s", translation)
            socketio.emit("translation_discord", {"text": translation, "direction": "es_out"})

            t2 = time.perf_counter()
            mp3_bytes = text_to_speech(translation)
            ms_tts = int((time.perf_counter() - t2) * 1000)
            if not mp3_bytes:
                return
            state.stats["tts_calls"] += 1

            listen = _resolve_discord_listen_index()
            t3 = time.perf_counter()
            if listen is not None:
                play_audio_bytes(
                    mp3_bytes,
                    playback_device_index=listen,
                    include_streamer_monitor=False,
                )
            else:
                play_audio_bytes(mp3_bytes, include_streamer_monitor=False)
            ms_play = int((time.perf_counter() - t3) * 1000)

            latency_ms = int((time.perf_counter() - t_start) * 1000)
            log.info(
                "Discord collab breakdown (ms): whisper=%d translate=%d tts=%d play=%d | total=%d",
                ms_whisper,
                ms_translate,
                ms_tts,
                ms_play,
                latency_ms,
            )
        except Exception as exc:
            log.error("Discord collab pipeline error: %s", exc, exc_info=True)


def process_audio_segment(audio: np.ndarray, sample_rate: int):
    """
    Full pipeline for one speech segment:
    Whisper → DeepL → ElevenLabs → VB-Cable playback
    """
    with _voice_pipeline_lock:
        t_start = time.perf_counter()

        try:
            # 1. Transcribe
            log.info("Transcribing segment (%.1f s)...", len(audio) / sample_rate)
            t_whisper0 = time.perf_counter()
            transcript = transcribe_audio(audio, sample_rate)
            ms_whisper = int((time.perf_counter() - t_whisper0) * 1000)
            if not transcript:
                return
            cleaned = _clean_transcript_for_pipeline(transcript)
            if not cleaned:
                log.info(
                    "Skipping transcript (only watermark/noise): %s",
                    transcript[:240] + ("…" if len(transcript) > 240 else ""),
                )
                return
            if cleaned != transcript.strip():
                log.debug("Transcript cleaned (watermark removed): %r → %r", transcript[:120], cleaned[:120])
            transcript = cleaned
            log.info("Transcript: %s", transcript)
            state.last_transcript = transcript
            state.stats["transcriptions"] += 1
            if not _cfg_bool(cfg.get("voice_public_english_only"), False):
                socketio.emit("transcript", {"text": transcript})

            # 2. Translate
            t_tr0 = time.perf_counter()
            translation = translate_text(transcript)
            ms_translate = int((time.perf_counter() - t_tr0) * 1000)
            if not translation:
                return
            log.info("Translation: %s", translation)
            state.last_translation = translation
            state.stats["translations"] += 1
            socketio.emit("translation", {"text": translation})

            # 3. TTS
            t_tts0 = time.perf_counter()
            mp3_bytes = text_to_speech(translation)
            ms_tts = int((time.perf_counter() - t_tts0) * 1000)
            if not mp3_bytes:
                return
            state.stats["tts_calls"] += 1

            # 4. Play through virtual cable (collab: English to Discord uplink device)
            t_play0 = time.perf_counter()
            collab = _cfg_bool(cfg.get("discord_collab_mode"), False)
            uplink = _resolve_discord_uplink_index() if collab else None
            if collab and uplink is not None:
                play_audio_bytes(mp3_bytes, playback_device_index=uplink)
            else:
                play_audio_bytes(mp3_bytes)
            ms_play = int((time.perf_counter() - t_play0) * 1000)

            # Latency tracking
            latency_ms = int((time.perf_counter() - t_start) * 1000)
            state.stats["_latencies"].append(latency_ms)
            state.stats["_latencies"] = state.stats["_latencies"][-50:]  # rolling window
            state.stats["avg_latency_ms"] = int(
                sum(state.stats["_latencies"]) / len(state.stats["_latencies"])
            )
            bd = {
                "whisper": ms_whisper,
                "translate": ms_translate,
                "tts": ms_tts,
                "play": ms_play,
                "total": latency_ms,
            }
            state.stats["pipeline_breakdown_ms"] = bd
            state.stats["latency_dominant_stage"] = _dominant_latency_stage(bd)
            _append_pipeline_breakdown_history(bd)
            log.info(
                "Pipeline breakdown (ms): whisper=%d translate=%d tts=%d play=%d | total=%d | dominant=%s",
                ms_whisper,
                ms_translate,
                ms_tts,
                ms_play,
                latency_ms,
                state.stats["latency_dominant_stage"],
            )
            socketio.emit("stats", state.stats)

        except Exception as exc:
            log.error("Pipeline error: %s", exc, exc_info=True)
            socketio.emit("error", {"message": str(exc)})


# ─────────────────────────────────────────────
# ── KICK.COM CHAT READER ──────────────────────
# ─────────────────────────────────────────────

def kick_pusher_ws_url() -> str:
    """Build Pusher WebSocket URL from cfg (Kick rotates app keys / clusters)."""
    key = (cfg.get("kick_pusher_key") or "32cbd69e4b950bf97679").strip()
    cluster = (cfg.get("kick_pusher_cluster") or "us2").strip()
    cluster = cluster.removeprefix("ws-")
    return (
        f"wss://ws-{cluster}.pusher.com/app/{key}"
        f"?protocol=7&client=js&version=7.6.0&flash=false"
    )


def _kick_chat_fingerprint(msg_data: dict) -> str:
    """Stable key for one chat line (Kick / Pusher may deliver the same event twice)."""
    mid = msg_data.get("id")
    if mid is not None:
        return f"id:{mid}"
    nested = msg_data.get("message")
    if isinstance(nested, dict) and nested.get("id") is not None:
        return f"id:{nested['id']}"
    sender = (msg_data.get("sender") or {}).get("username", "")
    content = msg_data.get("content", "")
    created = msg_data.get("created_at")
    slug = msg_data.get("slug") or ""
    if created is not None:
        return f"t:{created}|u:{sender}|c:{content}|s:{slug}"
    raw = json.dumps(msg_data, sort_keys=True, separators=(",", ":"), default=str)
    return "h:" + hashlib.sha256(raw.encode()).hexdigest()


def _parse_chatroom_id_from_channel_payload(data: dict) -> int | None:
    """Kick public channel JSON may nest chatroom under top-level or under data."""
    if not isinstance(data, dict):
        return None
    chat = data.get("chatroom")
    if isinstance(chat, dict) and chat.get("id") is not None:
        try:
            return int(chat["id"])
        except (TypeError, ValueError):
            pass
    inner = data.get("data")
    if isinstance(inner, dict):
        chat = inner.get("chatroom")
        if isinstance(chat, dict) and chat.get("id") is not None:
            try:
                return int(chat["id"])
            except (TypeError, ValueError):
                pass
    return None


def fetch_kick_chatroom_id(slug: str) -> int | None:
    """Resolve numeric chatroom id from channel slug (required for chatrooms.{id}.v2)."""
    url = f"https://kick.com/api/v2/channels/{slug}"
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36"
        ),
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "en-US,en;q=0.9",
        "Referer": f"https://kick.com/{slug}",
        "Origin": "https://kick.com",
    }
    try:
        r = requests.get(url, headers=headers, timeout=15)
        if r.status_code == 403:
            try:
                from curl_cffi import requests as curl_requests

                log.info("Kick channel API returned 403 with requests — retrying with curl_cffi (browser TLS).")
                r = curl_requests.get(
                    url,
                    headers=headers,
                    impersonate="chrome120",
                    timeout=20,
                )
            except ImportError:
                log.error(
                    "Kick 403 and curl-cffi is not installed. Open CMD in this folder and run:\n"
                    "  python -m pip install curl-cffi\n"
                    "(Use the same `python` you use to run app.py.) Then restart the app. "
                    "Or set kick_chatroom_id in config.json — open %s in a browser, copy chatroom.id.",
                    url,
                )
                return None
            except Exception as exc:
                log.warning("Kick curl_cffi retry failed: %s", exc)
        if r.status_code != 200:
            log.error(
                "Kick channel API HTTP %s for %s — open %s in a browser, copy chatroom.id into "
                "kick_chatroom_id in config.json.",
                r.status_code,
                slug,
                url,
            )
            return None
        data = r.json()
        cid = _parse_chatroom_id_from_channel_payload(data)
        if cid is None:
            log.error(
                "Kick API returned no chatroom.id for channel '%s' (response keys: %s)",
                slug,
                list(data.keys())[:20] if isinstance(data, dict) else type(data),
            )
            return None
        return cid
    except Exception as exc:
        log.error("Kick channel lookup failed: %s", exc)
        return None


def _kick_is_chat_message_event(event: str) -> bool:
    """Kick Pusher event name for new chat lines (tolerate minor API string changes)."""
    if not event:
        return False
    if event == "App\\Events\\ChatMessageEvent":
        return True
    ev = event.replace("/", "\\")
    return "ChatMessageEvent" in ev and "Chat" in ev


def kick_chat_loop():
    """
    Connect to Kick.com Pusher WebSocket, subscribe to the channel's
    chatroom, translate incoming messages, and broadcast to the overlay.
    """
    channel = cfg.get("kick_channel", "").strip()
    if not channel:
        log.warning("No kick_channel configured — chat reader disabled.")
        state.chat_active = False
        return

    chatroom_id = cfg.get("kick_chatroom_id")
    if chatroom_id is not None and chatroom_id != "":
        try:
            chatroom_id = int(chatroom_id)
        except (TypeError, ValueError):
            log.error("kick_chatroom_id must be an integer, got: %r", chatroom_id)
            state.chat_active = False
            return
    else:
        chatroom_id = fetch_kick_chatroom_id(channel)
    if not chatroom_id:
        log.error(
            "Could not resolve Kick chatroom id for '%s'. "
            "Open https://kick.com/api/v2/channels/%s in a browser, copy chatroom.id into "
            "config.json as \"kick_chatroom_id\".",
            channel,
            channel,
        )
        state.chat_active = False
        socketio.emit(
            "error",
            {"message": "Kick chat: could not resolve chatroom id (see server log)."},
        )
        return

    ws_url = kick_pusher_ws_url()
    log.info("Connecting to Kick chat for channel: %s (chatroom_id=%s)", channel, chatroom_id)

    # Bounded dedupe: same chat event sometimes arrives twice from Pusher.
    _dedup_order: deque[str] = deque()
    _dedup_set: set[str] = set()
    _dedup_max = 2048

    def _dedup_register(fp: str) -> bool:
        """Return True if this is a new message, False if duplicate."""
        if fp in _dedup_set:
            return False
        _dedup_set.add(fp)
        _dedup_order.append(fp)
        while len(_dedup_order) > _dedup_max:
            old = _dedup_order.popleft()
            _dedup_set.discard(old)
        return True

    def on_message(ws, raw):
        try:
            data = json.loads(raw)
            event = data.get("event", "")

            # Pusher connection handshake
            if event == "pusher:connection_established":
                raw_cd = data.get("data", "{}")
                if isinstance(raw_cd, str):
                    conn_data = json.loads(raw_cd)
                elif isinstance(raw_cd, dict):
                    conn_data = raw_cd
                else:
                    conn_data = {}
                log.info("Pusher connected. socket_id=%s", conn_data.get("socket_id"))
                # Primary channel; legacy names duplicate the same messages — enable only if chat missing.
                ch_list = [f"chatrooms.{chatroom_id}.v2"]
                if cfg.get("kick_chat_subscribe_legacy_channels"):
                    ch_list.extend(
                        (
                            f"chatrooms.{chatroom_id}",
                            f"chatroom_{chatroom_id}",
                        )
                    )
                for ch in ch_list:
                    subscribe_payload = json.dumps({
                        "event": "pusher:subscribe",
                        "data": {"auth": "", "channel": ch},
                    })
                    ws.send(subscribe_payload)
                    log.info("Kick subscribe sent: %s", ch)

            elif event == "pusher:subscription_succeeded":
                raw_sd = data.get("data", "{}")
                try:
                    chinfo = json.loads(raw_sd) if isinstance(raw_sd, str) else raw_sd
                    log.info("Kick Pusher subscribed: %s", (chinfo or {}).get("channel", raw_sd))
                except json.JSONDecodeError:
                    log.info("Kick Pusher subscription_succeeded: %s", raw_sd)

            elif event == "pusher:subscription_error":
                raw = data.get("data", "")
                log.error("Kick Pusher subscription_error: %s", raw[:500])
                socketio.emit(
                    "error",
                    {"message": "Kick chat: subscription failed — check kick_pusher_key / kick_pusher_cluster in config (see log)."},
                )

            elif _kick_is_chat_message_event(event):
                raw_md = data.get("data", "{}")
                msg_data = json.loads(raw_md) if isinstance(raw_md, str) else (raw_md if isinstance(raw_md, dict) else {})
                fp = _kick_chat_fingerprint(msg_data)
                if not _dedup_register(fp):
                    log.debug("Skipping duplicate Kick chat event (%s)", fp[:120])
                    return

                sender = (msg_data.get("sender") or {}).get("username", "Anonymous")
                content = msg_data.get("content", "")
                if not content:
                    return

                log.debug("Chat [%s]: %s", sender, content)

                # Translate chat message (non-blocking)
                try:
                    translated = translate_chat_for_overlay(content)
                except Exception as te:
                    translated = content   # fallback: show original
                    log.warning("Chat translation failed: %s", te)

                message = {
                    "sender": sender,
                    "original": content,
                    "translated": translated,
                    "timestamp": int(time.time())
                }
                state.chat_messages.append(message)
                # Keep only the last N messages in memory
                state.chat_messages = state.chat_messages[-cfg["overlay_max_messages"]:]
                state.stats["chat_messages_processed"] += 1

                # Broadcast to dashboard and overlay
                socketio.emit("chat_message", message)
                log.info("Chat [%s]: %s → %s", sender, content, translated)

                # Optional: post English to Kick via official API (requires OAuth + chat:write)
                if cfg.get("kick_oauth_enabled") and cfg.get("kick_post_translated_to_chat"):
                    if (
                        translated
                        and translated.strip() != content.strip()
                        and "[emote:" not in content.lower()
                        and not content.strip().startswith("!")
                    ):
                        prefix = str(cfg.get("kick_post_chat_prefix") or "")
                        line = (prefix + translated)[:450]
                        threading.Thread(
                            target=_kick_post_translation_worker,
                            args=(line,),
                            daemon=True,
                        ).start()

        except Exception as exc:
            log.error("Chat message error: %s", exc)

    def on_error(ws, error):
        log.error("Kick WS error: %s", error)
        socketio.emit("error", {"message": f"Chat error: {error}"})

    def on_close(ws, close_status_code, close_msg):
        log.info("Kick WS closed (%s)", close_status_code)
        state.chat_active = False

    def on_open(ws):
        log.info("Kick WS opened.")
        state.chat_active = True
        socketio.emit("chat_status", {"active": True})

    while state.chat_active:
        try:
            ws = websocket.WebSocketApp(
                ws_url,
                on_open=on_open,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close
            )
            ws.run_forever(ping_interval=30, ping_timeout=10)
        except Exception as exc:
            log.error("WebSocket crashed: %s — reconnecting in 5s", exc)
        if state.chat_active:
            time.sleep(5)   # reconnect delay


# ─────────────────────────────────────────────
# ── KICK OFFICIAL API (OAuth 2.1 + PKCE) ─────
# Optional: post translated lines to chat, or future authenticated calls.
# Docs: https://github.com/KickEngineering/KickDevDocs
# ─────────────────────────────────────────────

KICK_OAUTH_BASE = "https://id.kick.com"
KICK_API_PUBLIC = "https://api.kick.com/public/v1"
KICK_OAUTH_TOKEN_PATH = APP_ROOT / "kick_oauth_tokens.json"
# PKCE verifier stored here so Kick → localhost redirect still works if the session cookie is dropped.
KICK_OAUTH_PENDING_DIR = APP_ROOT / ".kick_oauth_pending"
_kick_oauth_file_lock = threading.RLock()


def _kick_oauth_pending_cleanup() -> None:
    """Remove stale pending PKCE files (older than 15 minutes)."""
    try:
        KICK_OAUTH_PENDING_DIR.mkdir(parents=True, exist_ok=True)
        now = time.time()
        for p in KICK_OAUTH_PENDING_DIR.glob("*.json"):
            try:
                with open(p, "r", encoding="utf-8") as f:
                    created = float(json.load(f).get("created", 0))
                if now - created > 900:
                    p.unlink(missing_ok=True)
            except OSError:
                pass
    except OSError:
        pass


def _kick_oauth_pending_save(state: str, verifier: str) -> None:
    safe = "".join(c for c in state if c.isalnum() or c in "-_")[:200]
    if not safe:
        raise ValueError("invalid OAuth state")
    KICK_OAUTH_PENDING_DIR.mkdir(parents=True, exist_ok=True)
    path = KICK_OAUTH_PENDING_DIR / f"{safe}.json"
    with open(path, "w", encoding="utf-8") as f:
        json.dump({"verifier": verifier, "created": time.time()}, f)


def _kick_oauth_pending_pop(state: str | None) -> str | None:
    """Load and delete pending PKCE verifier for this OAuth state."""
    if not state:
        return None
    safe = "".join(c for c in state if c.isalnum() or c in "-_")[:200]
    path = KICK_OAUTH_PENDING_DIR / f"{safe}.json"
    if not path.exists():
        return None
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
        v = data.get("verifier")
        path.unlink(missing_ok=True)
        return v
    except Exception as exc:
        log.warning("Kick OAuth pending read failed: %s", exc)
        return None


def _pkce_verifier() -> str:
    v = secrets.token_urlsafe(48)
    return v[:128] if len(v) > 128 else v


def _pkce_challenge(verifier: str) -> str:
    digest = hashlib.sha256(verifier.encode("utf-8")).digest()
    return base64.urlsafe_b64encode(digest).decode("ascii").rstrip("=")


def kick_oauth_tokens_load() -> dict | None:
    with _kick_oauth_file_lock:
        if not KICK_OAUTH_TOKEN_PATH.exists():
            return None
        try:
            with open(KICK_OAUTH_TOKEN_PATH, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception as exc:
            log.error("Failed to read %s: %s", KICK_OAUTH_TOKEN_PATH, exc)
            return None


def kick_oauth_tokens_save(data: dict) -> None:
    with _kick_oauth_file_lock:
        with open(KICK_OAUTH_TOKEN_PATH, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)


def kick_oauth_exchange_code(code: str, code_verifier: str) -> dict | None:
    data = {
        "grant_type": "authorization_code",
        "client_id": cfg["kick_client_id"].strip(),
        "client_secret": cfg["kick_client_secret"].strip(),
        "redirect_uri": cfg["kick_redirect_uri"].strip(),
        "code_verifier": code_verifier,
        "code": code,
    }
    r = requests.post(
        f"{KICK_OAUTH_BASE}/oauth/token",
        data=data,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        timeout=45,
    )
    if r.status_code != 200:
        log.error("Kick OAuth token exchange failed: %s %s", r.status_code, r.text[:800])
        return None
    return r.json()


def kick_oauth_refresh_tokens(refresh_token: str) -> dict | None:
    data = {
        "grant_type": "refresh_token",
        "client_id": cfg["kick_client_id"].strip(),
        "client_secret": cfg["kick_client_secret"].strip(),
        "refresh_token": refresh_token,
    }
    r = requests.post(
        f"{KICK_OAUTH_BASE}/oauth/token",
        data=data,
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        timeout=45,
    )
    if r.status_code != 200:
        log.error("Kick OAuth refresh failed: %s %s", r.status_code, r.text[:800])
        return None
    return r.json()


def kick_api_broadcaster_user_id(access_token: str) -> str | None:
    r = requests.get(
        f"{KICK_API_PUBLIC}/channels",
        headers={
            "Authorization": f"Bearer {access_token}",
            "Accept": "application/json",
        },
        timeout=30,
    )
    if r.status_code != 200:
        log.error("Kick GET /public/v1/channels failed: %s %s", r.status_code, r.text[:600])
        return None
    body = r.json()
    rows = body.get("data") or []
    if not rows:
        log.error("Kick /channels returned empty data")
        return None
    uid = rows[0].get("broadcaster_user_id")
    return str(uid) if uid is not None else None


def kick_oauth_finish_login(code: str, code_verifier: str) -> bool:
    payload = kick_oauth_exchange_code(code, code_verifier)
    if not payload:
        return False
    access = payload.get("access_token")
    refresh = payload.get("refresh_token", "")
    if not access or not refresh:
        log.error("Kick OAuth response missing tokens: %s", list(payload.keys()))
        return False
    expires_in = int(payload.get("expires_in", 3600))
    broadcaster_id = kick_api_broadcaster_user_id(access)
    if not broadcaster_id:
        return False
    kick_oauth_tokens_save({
        "broadcaster_user_id": broadcaster_id,
        "access_token": access,
        "refresh_token": refresh,
        "expires_at": int(time.time()) + expires_in,
    })
    log.info("Kick OAuth tokens saved for broadcaster_user_id=%s", broadcaster_id)
    return True


def kick_oauth_ensure_access_token() -> str | None:
    """Return a valid access token, refreshing the on-disk bundle if near expiry."""
    with _kick_oauth_file_lock:
        tok = kick_oauth_tokens_load()
        if not tok:
            return None
        now = int(time.time())
        exp = int(tok.get("expires_at", 0))
        access = tok.get("access_token")
        refresh_tok = tok.get("refresh_token")
        broadcaster_user_id = tok.get("broadcaster_user_id")
        if not access or not refresh_tok or not broadcaster_user_id:
            return None
        if exp - now > 120:
            return access
        new = kick_oauth_refresh_tokens(refresh_tok)
        if not new:
            return None
        access = new["access_token"]
        refresh_tok = new.get("refresh_token", refresh_tok)
        expires_in = int(new.get("expires_in", 3600))
        kick_oauth_tokens_save({
            "broadcaster_user_id": broadcaster_user_id,
            "access_token": access,
            "refresh_token": refresh_tok,
            "expires_at": now + expires_in,
        })
        return access


def kick_post_translation_to_chat(text: str) -> bool:
    """POST translated text to Kick chat via official API (requires chat:write)."""
    if not cfg.get("kick_oauth_enabled"):
        return False
    token = kick_oauth_ensure_access_token()
    if not token:
        log.warning(
            "Kick OAuth: no valid tokens. Open http://localhost:%s/kick/oauth/login "
            "in a browser (same PC) after setting kick_oauth_enabled and client credentials.",
            cfg.get("flask_port", 5000),
        )
        return False
    body = {"content": text[:450], "type": "bot"}
    r = requests.post(
        f"{KICK_API_PUBLIC}/chat",
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "Content-Type": "application/json",
        },
        json=body,
        timeout=30,
    )
    if r.status_code != 200:
        log.error("Kick POST /public/v1/chat failed: %s %s", r.status_code, r.text[:600])
        return False
    log.info("Kick OAuth: posted message to chat (len=%d)", len(body["content"]))
    return True


def _kick_post_translation_worker(line: str) -> None:
    try:
        kick_post_translation_to_chat(line)
    except Exception as exc:
        log.error("Kick post translation worker: %s", exc)


def _append_pipeline_breakdown_history(bd: dict) -> None:
    """Keep last segments for latency diagnostics (main mic path)."""
    state.pipeline_breakdown_history.append(dict(bd))
    state.pipeline_breakdown_history[:] = state.pipeline_breakdown_history[-30:]


def _pipeline_stage_averages_ms() -> dict[str, float]:
    h = state.pipeline_breakdown_history
    if not h:
        return {}
    keys = ("whisper", "translate", "tts", "play", "total")
    out: dict[str, float] = {}
    for k in keys:
        vals = [float(x.get(k, 0) or 0) for x in h]
        out[k] = round(sum(vals) / len(vals), 1)
    return out


def _dominant_latency_stage(bd: dict) -> str:
    """Which stage used the most time in the last segment (for dashboards)."""
    parts = [
        (int(bd.get("whisper", 0) or 0), "whisper"),
        (int(bd.get("translate", 0) or 0), "translate"),
        (int(bd.get("tts", 0) or 0), "tts"),
        (int(bd.get("play", 0) or 0), "play"),
    ]
    parts.sort(key=lambda x: -x[0])
    return parts[0][1]


# ─────────────────────────────────────────────
# ── FLASK ROUTES ──────────────────────────────
# ─────────────────────────────────────────────

@app.route("/")
def index():
    return render_template("index.html", config=cfg, lan_ip=_detect_lan_ipv4())


@app.route("/overlay")
def overlay():
    """Combined chat + voice OBS overlay. Prefer /overlay/chat + /overlay/subtitles for two Browser Sources."""
    return render_template("overlay.html", config=cfg)


@app.route("/overlay/chat")
def overlay_chat_only():
    """OBS Browser Source — Kick chat only (use with /overlay/subtitles as second source)."""
    return render_template("overlay_chat.html", config=cfg)


@app.route("/overlay/subtitles")
def overlay_subtitles_only():
    """OBS Browser Source — voice subtitles only."""
    return render_template("overlay_subtitles.html", config=cfg)


@app.route("/api/config", methods=["GET"])
def get_config():
    """Return sanitized config (no secret values). Includes secrets_present booleans."""
    safe: dict = {}
    for k, v in cfg.items():
        lk = k.lower()
        if "secret" in lk or "api_key" in lk or lk.endswith("_key"):
            continue
        safe[k] = v
    safe["secrets_present"] = {
        "openai_api_key": bool((cfg.get("openai_api_key") or "").strip()),
        "deepl_api_key": bool((cfg.get("deepl_api_key") or "").strip()),
        "elevenlabs_api_key": bool((cfg.get("elevenlabs_api_key") or "").strip()),
        "google_translate_api_key": bool((cfg.get("google_translate_api_key") or "").strip()),
        "kick_client_secret": bool((cfg.get("kick_client_secret") or "").strip()),
    }
    return jsonify(safe)


@app.route("/api/diagnostics", methods=["GET"])
def api_diagnostics():
    """
    Latency / bottleneck hints for the client (main voice pipeline).
    Does not expose secrets. Safe to open in a browser while debugging.
    """
    av = _pipeline_stage_averages_ms()
    hist = list(state.pipeline_breakdown_history)
    last = state.stats.get("pipeline_breakdown_ms")
    dominant = state.stats.get("latency_dominant_stage")
    notes = [
        "dominant_stage compares whisper (OpenAI), translate (DeepL/Google), tts (ElevenLabs), play (local PortAudio) for the last segment.",
        "Large whisper/translate/tts values usually mean network + cloud API time, not distance to Kick.",
        "Hosting only this Flask UI closer to Kick does not shorten OpenAI or ElevenLabs round-trips; keep real-time voice on the stream PC.",
        "voice_public_english_only hides Spanish source text on dashboard + overlays; OBS must still use only the English/VB-Cable track so viewers do not hear room Spanish.",
        "audio_routing: mic_device_name / output_device_name / streamer_monitoring_device override indices when non-empty; see resolved block.",
    ]
    try:
        audio_routing = _resolved_audio_routing_snapshot()
    except Exception as exc:
        audio_routing = {"error": str(exc)}
    return jsonify(
        {
            "translation_active": state.translation_active,
            "last_breakdown_ms": last,
            "dominant_stage_last": dominant,
            "averages_ms_last_n": av,
            "history_count": len(hist),
            "history_last_10_ms": hist[-10:],
            "notes": notes,
            "audio_routing": audio_routing,
        }
    )


def _discord_collab_config_warnings() -> list[str]:
    """Non-fatal issues with Discord collab wiring (two VB-Cable paths recommended)."""
    out: list[str] = []
    if not _cfg_bool(cfg.get("discord_collab_mode"), False):
        return out
    di = _resolve_discord_loopback_index()
    up = _resolve_discord_uplink_index()
    ls = _resolve_discord_listen_index()
    if di is not None and up is not None and di == up:
        out.append(
            "Discord collab: loopback and uplink must be different device indices "
            "(Cable A capture vs Cable B playback — install VB-Cable A+B or two virtual pairs)."
        )
    if di is None and up is not None:
        out.append(
            "Discord collab: loopback capture index is empty — partner voice will not be translated to Spanish in your ears."
        )
    if di is not None and up is None:
        out.append(
            "Discord collab: uplink playback index is empty — English TTS may not reach Discord’s mic path."
        )
    if di is not None and ls is None:
        out.append(
            "Discord collab: set Listen playback index to your headphones so Spanish TTS does not use Windows default output."
        )
    return out


@app.route("/api/config", methods=["POST"])
def update_config():
    """Update config; empty strings for API keys leave existing secrets unchanged."""
    updates = request.get_json() or {}
    for k, v in updates.items():
        if k == "secrets_present":
            continue
        lk = str(k).lower()
        is_secret = (
            ("secret" in lk or "api_key" in lk or lk.endswith("_key"))
            and k != "kick_oauth_scopes"
        )
        if isinstance(v, str) and (
            is_secret
            or k == "elevenlabs_voice_id"
            or k
            in (
                "mic_device_name",
                "output_device_name",
                "streamer_monitoring_device",
                "discord_collab_loopback_device_name",
                "discord_collab_uplink_output_name",
                "discord_collab_listen_device_name",
            )
        ):
            v = v.strip()
        if is_secret and (v is None or (isinstance(v, str) and not v.strip())):
            continue
        if k == "smart_audio_routing":
            cfg[k] = _cfg_bool(v, False)
            continue
        if k == "client_simple_defaults":
            cfg[k] = _cfg_bool(v, False)
            continue
        if k == "mic_device_index":
            cfg[k] = _cfg_int_or_none(v)
            continue
        if k == "output_device_index":
            cfg[k] = _cfg_int_or_none(v)
            continue
        if k == "discord_collab_mode":
            cfg[k] = _cfg_bool(v, False)
            continue
        if k in (
            "discord_collab_loopback_device_index",
            "discord_collab_uplink_output_index",
            "discord_collab_listen_output_index",
        ):
            cfg[k] = _cfg_int_or_none(v)
            continue
        if k == "discord_collab_silence_rms":
            try:
                cfg[k] = float(v)
            except (TypeError, ValueError):
                cfg[k] = 800.0
            continue
        if k == "voice_public_english_only":
            cfg[k] = _cfg_bool(v, False)
            continue
        cfg[k] = v
    with open(CONFIG_PATH, "w") as f:
        json.dump(cfg, f, indent=2)
    warnings = _discord_collab_config_warnings()
    for w in warnings:
        log.warning("%s", w)
    return jsonify({"status": "saved", "warnings": warnings})


@app.route("/api/shutdown", methods=["POST"])
def shutdown_server():
    """Stop this process (dashboard power-off). Confirms full exit — RESTART via run.bat later."""

    def _exit_soon() -> None:
        time.sleep(0.3)
        os._exit(0)

    log.warning("Shutdown requested via POST /api/shutdown")
    threading.Thread(target=_exit_soon, daemon=True).start()
    return jsonify({"status": "shutting_down"})


@app.route("/healthz")
@app.route("/api/health")
def healthz():
    """Lightweight health check for load balancers / uptime monitors (no secrets)."""
    return jsonify({
        "status": "ok",
        "audio_available": AUDIO_AVAILABLE,
        "audio_mode": str(cfg.get("audio_mode") or "auto"),
        "chat_active": state.chat_active,
        "translation_active": state.translation_active,
    })


@app.route("/api/devices")
def list_devices():
    """List available audio input/output devices (empty on headless/server hosts)."""
    if not AUDIO_AVAILABLE:
        return jsonify([])
    try:
        devices = sd.query_devices()
    except Exception as exc:
        log.warning("/api/devices: could not query devices: %s", exc)
        return jsonify([])
    result = []
    for i, d in enumerate(devices):
        result.append({
            "index": i,
            "name": d["name"],
            "inputs": d["max_input_channels"],
            "outputs": d["max_output_channels"],
            "default_sr": d["default_samplerate"]
        })
    return jsonify(result)


def log_audio_devices_summary(tag: str) -> None:
    """
    Log the same device list the dashboard shows (/api/devices) to the terminal.
    Share these lines when debugging wrong mic/output on another PC.
    """
    if not AUDIO_AVAILABLE:
        log.info("── Audio devices (%s): audio disabled on this host (server/headless) ──", tag)
        return
    try:
        devices = sd.query_devices()
        di_raw, dout_raw = sd.default.device
        di = int(di_raw) if di_raw is not None else -1
        dout = int(dout_raw) if dout_raw is not None else -1
        din_name = devices[di]["name"] if 0 <= di < len(devices) else "?"
        dout_name = devices[dout]["name"] if 0 <= dout < len(devices) else "?"
        log.info("── Audio devices (%s) — same data as dashboard device dropdowns ──", tag)
        log.info("Windows default INPUT  = index %s → %r", di, din_name)
        log.info("Windows default OUTPUT = index %s → %r", dout, dout_name)
        for i, d in enumerate(devices):
            ins = int(d.get("max_input_channels") or 0)
            outs = int(d.get("max_output_channels") or 0)
            if ins > 0 or outs > 0:
                log.info("  [%3d]  in_ch=%d  out_ch=%d  %s", i, ins, outs, d.get("name", "?"))
        log.info("── end audio devices (%s) ──", tag)
    except Exception as exc:
        log.warning("Could not list audio devices (%s): %s", tag, exc)


def start_translation_internal() -> str:
    """Start voice capture + STT pipeline. Returns status: started | already_running | audio_unavailable."""
    if not AUDIO_AVAILABLE:
        log.warning(
            "Voice translation requested but audio is disabled on this host (server/headless). "
            "Run on the streamer's PC with a mic + speakers."
        )
        return "audio_unavailable"
    if state.translation_active:
        return "already_running"
    state.translation_active = True
    state.voice_peak_rms = 0.0
    state.voice_session_started_at = time.perf_counter()
    while not state.audio_queue.empty():
        state.audio_queue.get_nowait()
    while not state.discord_collab_queue.empty():
        try:
            state.discord_collab_queue.get_nowait()
        except queue.Empty:
            break
    state.audio_thread = threading.Thread(target=audio_capture_loop, daemon=True)
    state.audio_thread.start()
    log.info("Translation pipeline started.")
    log_audio_devices_summary("voice start — copy block below when asking for help")
    log_resolved_audio_routing("voice start")
    log.info(
        "Device routing: smart_audio_routing=%s client_simple_defaults=%s mic_device_name=%r mic_device_index=%s "
        "output_device_name=%r output_device_index=%s streamer_monitoring_device=%r",
        cfg.get("smart_audio_routing"),
        cfg.get("client_simple_defaults"),
        (cfg.get("mic_device_name") or "").strip(),
        cfg.get("mic_device_index"),
        (cfg.get("output_device_name") or "").strip(),
        cfg.get("output_device_index"),
        (cfg.get("streamer_monitoring_device") or "").strip(),
    )
    log.info("TTS output: %s", _describe_tts_output_route())
    if _cfg_bool(cfg.get("discord_collab_mode"), False):
        di = _resolve_discord_loopback_index()
        up = _resolve_discord_uplink_index()
        ls = _resolve_discord_listen_index()
        if di is not None:
            state.discord_collab_thread = threading.Thread(
                target=discord_collab_capture_loop,
                args=(di,),
                daemon=True,
            )
            state.discord_collab_thread.start()
            log.info(
                "discord_collab_mode ON: loopback capture index %s (Discord → cable → here); "
                "uplink_output index %s; listen_output index %s (null = default playback for Spanish TTS).",
                di,
                up,
                ls,
            )
        else:
            log.warning(
                "discord_collab_mode is true but loopback device is not resolved "
                "(set discord_collab_loopback_device_name or discord_collab_loopback_device_index) — "
                "only mic→English runs.",
            )
        for w in _discord_collab_config_warnings():
            log.warning("%s", w)
    log.info(
        "Stream audio: send only the English TTS track (e.g. VB-Cable) to OBS/encode — mute Spanish/game/"
        "browser/TV mix on the stream, or viewers hear both languages. Wave Link: do not route movie audio into Mic."
    )
    return "started"


def start_chat_internal() -> str:
    """Start Kick chat WebSocket thread. Returns status: started | already_running."""
    if state.chat_active:
        return "already_running"
    state.chat_active = True
    state.chat_thread = threading.Thread(target=kick_chat_loop, daemon=True)
    state.chat_thread.start()
    return "started"


@app.route("/api/translation/start", methods=["POST"])
def start_translation():
    status = start_translation_internal()
    if status == "audio_unavailable":
        return jsonify({
            "status": status,
            "message": "Voice translation needs a local microphone + speakers. This host runs in "
                       "server/headless mode (e.g. AWS). Run StreamTranslate on the streamer's PC.",
        }), 409
    return jsonify({"status": status})


@app.route("/api/translation/stop", methods=["POST"])
def stop_translation():
    state.translation_active = False
    started = state.voice_session_started_at
    peak = float(state.voice_peak_rms or 0.0)
    state.voice_session_started_at = None
    log.info("Translation pipeline stopped.")
    # Speech detection uses RMS ≈300 by default — helps support read client logs.
    _vad_thr = 300.0
    if started is not None:
        dur = time.perf_counter() - started
        if dur < 4.0:
            log.warning(
                "Voice was only ON for %.1fs — keep Voice Translation ON and speak Spanish ~10s before turning OFF. "
                "Peak mic RMS=%.0f (speech gate ~%.0f).",
                dur,
                peak,
                _vad_thr,
            )
        elif peak < _vad_thr and peak > 0:
            log.warning(
                "Peak mic RMS=%.0f stayed below speech gate ~%.0f — Windows / Wave Link input volume may be too low.",
                peak,
                _vad_thr,
            )
        elif peak >= _vad_thr:
            log.info(
                "Mic signal OK (peak RMS=%.0f). If there were still no Transcript lines, check language/API keys or speak longer phrases.",
                peak,
            )
    return jsonify({"status": "stopped"})


@app.route("/api/chat/start", methods=["POST"])
def start_chat():
    status = start_chat_internal()
    return jsonify({"status": status})


@app.route("/api/chat/stop", methods=["POST"])
def stop_chat():
    state.chat_active = False
    return jsonify({"status": "stopped"})


@app.route("/api/status")
def status():
    return jsonify({
        "translation_active": state.translation_active,
        "chat_active": state.chat_active,
        "last_transcript": state.last_transcript,
        "last_translation": state.last_translation,
        "stats": state.stats,
        "chat_messages": state.chat_messages[-cfg["overlay_max_messages"]:]
    })


@app.route("/api/chat/messages")
def get_chat_messages():
    return jsonify(state.chat_messages[-cfg["overlay_max_messages"]:])


@app.route("/api/elevenlabs/voices", methods=["GET"])
def elevenlabs_voices():
    """
    Fetch all voices from the ElevenLabs account — includes cloned + library voices.
    Returns [{voice_id, name, category}] sorted: cloned first, then library, then premade.
    """
    api_key = _elevenlabs_api_key_stripped()
    if not api_key:
        return jsonify({"error": "elevenlabs_api_key not set"}), 400
    try:
        resp = requests.get(
            "https://api.elevenlabs.io/v1/voices",
            headers={"xi-api-key": api_key},
            timeout=10,
        )
        if resp.status_code == 401:
            log.warning("ElevenLabs /v1/voices: 401 Unauthorized — check elevenlabs_api_key in config.")
            return jsonify({"error": "ElevenLabs API key is invalid or expired (401). Re-enter it in Settings and Save."}), 401
        resp.raise_for_status()
        raw = resp.json().get("voices", [])
        ORDER = {"cloned": 0, "generated": 1, "professional": 2, "premade": 3}
        voices = sorted(
            [
                {
                    "voice_id": v.get("voice_id", ""),
                    "name": v.get("name", ""),
                    "category": v.get("category", ""),
                }
                for v in raw
                if v.get("voice_id")
            ],
            key=lambda v: (ORDER.get(v["category"], 9), v["name"].lower()),
        )
        log.info("ElevenLabs voices fetched: %d total", len(voices))
        return jsonify({"voices": voices})
    except requests.exceptions.Timeout:
        log.warning("ElevenLabs /v1/voices: request timed out")
        return jsonify({"error": "ElevenLabs request timed out — check internet connection."}), 504
    except Exception as exc:
        log.error("ElevenLabs voices fetch error: %s", exc)
        return jsonify({"error": str(exc)}), 500


@app.route("/api/test/tts", methods=["POST"])
def test_tts():
    """Send a test phrase through the TTS pipeline."""
    text = request.get_json().get("text", "Hello, this is a TTS test.")
    try:
        mp3 = text_to_speech(text)
        if mp3:
            threading.Thread(target=play_audio_bytes, args=(mp3,), daemon=True).start()
            return jsonify({"status": "playing"})
        return jsonify({"status": "error", "message": "No audio returned"}), 500
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500


@app.route("/api/voice/translate", methods=["POST"])
def api_voice_translate():
    """Browser-mic voice translation (works on headless AWS — audio comes from the client).

    Expects multipart/form-data with an ``audio`` file (browser MediaRecorder blob).
    Optional form field ``direction``: ``es_en`` (Spanish→English, default) or
    ``en_es`` (English→Spanish). Returns transcript, translation, and base64 MP3 audio.
    """
    f = request.files.get("audio")
    if f is None:
        return jsonify({"status": "error", "message": "No audio file uploaded (field 'audio')."}), 400

    audio_bytes = f.read()
    if not audio_bytes:
        return jsonify({"status": "error", "message": "Empty audio upload."}), 400

    direction = (request.form.get("direction") or "es_en").strip().lower()
    if direction == "en_es":
        src_lang = "en"
    else:
        direction = "es_en"
        src_lang = "es"

    try:
        transcript = transcribe_audio_file(
            audio_bytes,
            f.filename or "audio.webm",
            whisper_language=src_lang,
        )
    except Exception as exc:
        log.warning("api_voice_translate: transcription failed: %s", exc)
        return jsonify({"status": "error", "message": f"Transcription failed: {exc}"}), 502

    transcript = (transcript or "").strip()
    if not transcript:
        return jsonify({"status": "empty", "message": "No speech detected.", "transcript": "", "translation": ""}), 200

    try:
        if direction == "en_es":
            translation = translate_text_en_to_es(transcript)
        else:
            translation = translate_text(transcript)
    except Exception as exc:
        log.warning("api_voice_translate: translation failed: %s", exc)
        return jsonify({"status": "error", "message": f"Translation failed: {exc}", "transcript": transcript}), 502

    translation = (translation or "").strip()

    audio_b64 = None
    tts_error = None
    try:
        mp3 = text_to_speech(translation)
        if mp3:
            audio_b64 = base64.b64encode(mp3).decode("ascii")
        else:
            tts_error = "No audio returned (check ElevenLabs key / voice id)."
    except Exception as exc:
        log.warning("api_voice_translate: TTS failed: %s", exc)
        tts_error = str(exc)

    try:
        socketio.emit("transcript", {"text": transcript})
        socketio.emit("translation", {"text": translation})
    except Exception:
        pass

    return jsonify({
        "status": "ok",
        "direction": direction,
        "transcript": transcript,
        "translation": translation,
        "audio_base64": audio_b64,
        "audio_mime": "audio/mpeg",
        "tts_error": tts_error,
    }), 200


@app.route("/kick/oauth/login")
def kick_oauth_login():
    """Start Kick OAuth 2.1 (PKCE). Register the same redirect_uri in the Kick developer app."""
    if not cfg.get("kick_oauth_enabled"):
        return (
            "kick_oauth_enabled is false in config.json — set true and restart the app.",
            400,
        )
    cid = (cfg.get("kick_client_id") or "").strip()
    sec = (cfg.get("kick_client_secret") or "").strip()
    redir = (cfg.get("kick_redirect_uri") or "").strip()
    if not cid or not sec or not redir:
        return "kick_client_id, kick_client_secret, and kick_redirect_uri must be set in config.json", 400

    scopes_raw = cfg.get("kick_oauth_scopes") or "chat:write channel:read user:read"
    if isinstance(scopes_raw, list):
        scope_str = " ".join(scopes_raw)
    else:
        scope_str = str(scopes_raw)

    _kick_oauth_pending_cleanup()
    verifier = _pkce_verifier()
    challenge = _pkce_challenge(verifier)
    oauth_state = secrets.token_urlsafe(16)
    _kick_oauth_pending_save(oauth_state, verifier)
    session["kick_pkce_verifier"] = verifier
    session["kick_oauth_state"] = oauth_state

    params = {
        "response_type": "code",
        "client_id": cid,
        "redirect_uri": redir,
        "scope": scope_str,
        "code_challenge": challenge,
        "code_challenge_method": "S256",
        "state": oauth_state,
    }
    auth_url = f"{KICK_OAUTH_BASE}/oauth/authorize?{urllib.parse.urlencode(params)}"
    log.info("Kick OAuth: redirecting browser to authorize URL")
    return redirect(auth_url)


def _kick_oauth_callback_help_html(msg: str) -> str:
    port = cfg.get("flask_port", 5000)
    login = f"http://127.0.0.1:{port}/kick/oauth/login"
    return f"""<!DOCTYPE html><html><head><meta charset="utf-8"><title>Kick OAuth</title></head>
<body style="font-family:sans-serif;max-width:560px;margin:2rem auto;padding:0 1rem;">
<h2>Kick OAuth</h2>
<p>{msg}</p>
<p><strong>Do not open this URL directly.</strong> Always start here:</p>
<p><a href="{login}">{login}</a></p>
<p>After you approve on Kick, you will be sent back automatically with <code>code</code> and <code>state</code> in the address bar.</p>
</body></html>"""


@app.route("/kick/oauth/callback")
def kick_oauth_callback():
    """OAuth redirect target — exchanges code for tokens and saves kick_oauth_tokens.json."""
    if request.args.get("error"):
        return (
            f"Kick OAuth error: {request.args.get('error')} — "
            f"{request.args.get('error_description', '')}",
            400,
        )
    oauth_state = request.args.get("state")
    code = request.args.get("code")
    # Prefer server-side pending file (survives cross-site redirect); fallback to Flask session.
    verifier = _kick_oauth_pending_pop(oauth_state)
    if not verifier and oauth_state == session.get("kick_oauth_state"):
        verifier = session.get("kick_pkce_verifier")
    if not code or not verifier:
        return (
            _kick_oauth_callback_help_html(
                "Missing <code>code</code> or PKCE verifier. That usually means this page was opened "
                "without going through Kick first (bookmark, refresh, or wrong tab)."
            ),
            400,
            {"Content-Type": "text/html; charset=utf-8"},
        )

    ok = kick_oauth_finish_login(code, verifier)
    session.pop("kick_pkce_verifier", None)
    session.pop("kick_oauth_state", None)
    if not ok:
        return "Token exchange failed — see server log for details.", 500
    return redirect("/?kick_oauth=success")


@app.route("/api/kick/oauth/status")
def kick_oauth_status():
    """Whether OAuth file exists (no token values returned)."""
    tok = kick_oauth_tokens_load()
    return jsonify({
        "kick_oauth_enabled": bool(cfg.get("kick_oauth_enabled")),
        "tokens_file_present": KICK_OAUTH_TOKEN_PATH.exists() and bool(tok),
        "kick_post_translated_to_chat": bool(cfg.get("kick_post_translated_to_chat")),
    })


@app.route("/api/kick/chat/send", methods=["POST"])
def kick_chat_send():
    """Post a line to Kick chat via official API (same as curl, but from the dashboard)."""
    if not cfg.get("kick_oauth_enabled"):
        return jsonify({"ok": False, "error": "kick_oauth_enabled is false in config."}), 400
    data = request.get_json() or {}
    raw = (data.get("message") or data.get("content") or "").strip()
    if not raw:
        return jsonify({"ok": False, "error": "message (or content) is required."}), 400
    apply_prefix = data.get("apply_prefix", True)
    if apply_prefix:
        prefix = str(cfg.get("kick_post_chat_prefix") or "")
        line = (prefix + raw)[:450]
    else:
        line = raw[:450]
    ok = kick_post_translation_to_chat(line)
    if ok:
        return jsonify({"ok": True})
    return jsonify({
        "ok": False,
        "error": "Kick API rejected or no token — open /kick/oauth/login on this PC, then check server log.",
    }), 502


# ─────────────────────────────────────────────
# ── SOCKETIO EVENTS ───────────────────────────
# ─────────────────────────────────────────────

@socketio.on("connect")
def on_connect():
    emit("status", {
        "translation_active": state.translation_active,
        "chat_active": state.chat_active,
        "stats": state.stats
    })
    # Dashboard opened after chat started: replay buffered lines (live-only before).
    recent = state.chat_messages[-int(cfg.get("overlay_max_messages", 8) or 8) :]
    if recent:
        emit("chat_history", {"messages": recent})


# ─────────────────────────────────────────────
# ── ENTRY POINT ───────────────────────────────
# ─────────────────────────────────────────────

if __name__ == "__main__":
    try:
        port = int(os.environ.get("PORT") or cfg.get("flask_port", 5000))
    except (TypeError, ValueError):
        port = 5000
    host = os.environ.get("HOST") or cfg.get("flask_host") or "0.0.0.0"
    log.info("StreamTranslate starting on http://%s:%d (audio_available=%s)", host, port, AUDIO_AVAILABLE)
    log.info("OBS overlays: http://localhost:%d/overlay  |  /overlay/chat  |  /overlay/subtitles", port)
    log_audio_devices_summary("on startup — dashboard dropdowns use these indices/names")
    log_resolved_audio_routing("on startup")

    if cfg.get("auto_start_chat_reader") and (cfg.get("kick_channel") or "").strip():
        start_chat_internal()
        log.info("auto_start_chat_reader: Kick chat reader thread launched.")
    if cfg.get("auto_start_voice_translation"):
        if AUDIO_AVAILABLE:
            start_translation_internal()
            log.info("auto_start_voice_translation: voice pipeline launched.")
        else:
            log.warning(
                "auto_start_voice_translation is on but audio is disabled on this host — skipping voice start."
            )

    socketio.run(app, host=host, port=port, debug=cfg.get("debug", False), allow_unsafe_werkzeug=True)
