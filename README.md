# StreamTranslate 🎙️→🇺🇸
**Real-time Spanish → English voice translation for live streaming**

Captures your microphone, transcribes Spanish speech via OpenAI Whisper, translates with DeepL, speaks the English result through ElevenLabs TTS via a VB-Cable virtual audio device, and simultaneously shows translated Kick.com chat in an OBS browser-source overlay.

---

## Quick Start

### 1. Prerequisites

| Requirement | Notes |
|---|---|
| Python 3.10+ | https://python.org |
| VB-Audio Virtual Cable | https://vb-audio.com/Cable — free, routes TTS audio to OBS |
| FFmpeg | https://ffmpeg.org/download.html — required for MP3 playback |
| API Keys | OpenAI, ElevenLabs, DeepL (see below) |

### 2. Install

```bash
# Clone or unzip the project folder, then:
cd streamtranslate
pip install -r requirements.txt
```

### 3. Configure

On first run, the app **creates `config.json`** next to `app.py` (or next to the `.exe`) with **empty default keys** if the file is missing. Edit **`config.json`** and add your API keys and **`kick_channel`**.

> **Delivering to a client:** zip the project folder **without** your personal **`config.json`**, **`kick_oauth_tokens.json`**, or **`.kick_oauth_pending/`** (the app creates a fresh `config.json` on first run). Never commit real keys. This repo’s `.gitignore` ignores those paths if you use Git.

**What the client does:** install Python / FFmpeg / VB-Cable → **`run.bat`** → edit **`config.json`** after first launch → open **`http://localhost:5000`**. With **`kick_channel`** set, Kick chat → overlay can auto-start (`auto_start_chat_reader`). Optional: **`build_exe.bat`** → ship **`dist\StreamTranslate.exe`** plus the **`templates`** folder is bundled inside the exe; still place a filled-in **`config.json`** next to the exe on their PC.

```json
{
  "openai_api_key":       "sk-...",
  "elevenlabs_api_key":   "...",
  "elevenlabs_voice_id":  "EXAVITQu4vr4xnSDxMaL",
  "deepl_api_key":        "...:fx",
  "kick_channel":         "your_channel_name",
  "output_device_index":  null
}
```

> **Tip:** After starting the app, open the dashboard at `http://localhost:5000` and use the **Devices** dropdowns to find your VB-Cable output device index. Set `output_device_index` to that number and save.

### 4. Run

**Windows:**
```
Double-click run.bat
```

**Manual:**
```bash
python app.py
```

### 5. Open Dashboard
Navigate to: **http://localhost:5000**

---

## Kick chat: public feed vs official API

| Goal | What you need |
|------|----------------|
| **Read live chat** and show **English in the OBS overlay** | **`kick_channel`** (and API keys for translation only). Uses Kick’s **public Pusher WebSocket** — **no** Kick Client ID / Secret required for this MVP path. |
| **Post** translated lines (or other writes) via Kick’s **official REST API** | Kick **Client ID**, **Client Secret**, `kick_oauth_enabled`: `true`, and a **one-time** browser login (`/kick/oauth/login`). Tokens are stored locally in `kick_oauth_tokens.json`. |

If the client provides a Kick **developer app**, put credentials only in **`config.json`** on their machine — **never** in chat, email body, or a public repo. If a secret was ever pasted in WhatsApp or similar, **rotate the Client Secret** in the Kick developer portal and update `config.json`.

---

## Kick official API (OAuth) — optional

By default, chat is still read via **Pusher** (same as before). If you want to use Kick’s **developer app** (Client ID + Secret) to **post** translated English into the live chat (bot message), enable OAuth:

| `config.json` key | Purpose |
|---|---|
| `kick_oauth_enabled` | `true` to enable OAuth routes and optional posting |
| `kick_client_id` | From Kick developer portal |
| `kick_client_secret` | From Kick developer portal — **never commit or paste in chat** |
| `kick_redirect_uri` | Must **exactly** match a redirect URL registered on the app (default: `http://localhost:5000/kick/oauth/callback`) |
| `kick_oauth_scopes` | Default `chat:write channel:read user:read` |
| `kick_post_translated_to_chat` | `true` to POST each translated line to chat (**can spam** — use carefully) |
| `kick_post_chat_prefix` | e.g. `[EN] ` prepended to the posted line |

**Client workflow (no curl):** With `kick_oauth_enabled` true, the dashboard shows **Kick — post to chat**. Use **Connect Kick account** once, then **Send to Kick chat** for manual tests. That calls the same Kick API as a `curl` POST — tokens stay on the PC.

**One-time login (while `python app.py` is running):**

1. Set the keys above, set `kick_oauth_enabled`: `true`, restart the app.  
2. Open the dashboard → **Connect Kick account**, or in a browser on the **same PC** go to: `http://localhost:5000/kick/oauth/login`  
3. Approve the Kick permission screen. You should land on the dashboard with `?kick_oauth=success`.  
4. Tokens are stored in **`kick_oauth_tokens.json`** next to the app (gitignored).

**API (for integrations only):** `POST /api/kick/chat/send` with JSON `{"message":"your text","apply_prefix":true}` — same behaviour as the dashboard button; localhost-only in normal use.

PKCE state is also saved under **`.kick_oauth_pending/`** so the callback still works if the browser does not send the Flask session cookie after Kick’s redirect.

**Check status (no secrets returned):** `GET http://localhost:5000/api/kick/oauth/status`

If `POST https://api.kick.com/...` returns **403** from a plain `requests` client, Kick may require a browser-like TLS stack — try running from a network that allows API access, or consult [Kick Dev Docs](https://github.com/KickEngineering/KickDevDocs) for current requirements.

---

## Client specification compliance (MVP)

This repository matches the agreed **prototype / MVP**: **Spanish → English** on **Windows**, with **client-supplied API keys**.

### Project goals (verbatim brief)

| # | Client goal | Status | Implementation |
|---|-------------|--------|------------------|
| 1 | Capture streamer’s voice (Spanish) | Met | `sounddevice` + RMS VAD; `mic_device_index` in `config.json` / dashboard |
| 2 | Translate to English in real time | Met | DeepL (default) or Google Cloud Translate via `translation_engine` |
| 3 | Natural-sounding English TTS | Met | ElevenLabs (`eleven_turbo_v2` in code) |
| 4 | Read Kick.com chat → translated English in OBS overlay | Met | Pusher WebSocket + `translate_text()` → Socket.IO → `templates/overlay.html` (Browser Source URL `/overlay`) |

### Technical stack (recommended or equivalent)

| Brief item | Implementation |
|---|---|
| STT: Whisper (local) or Deepgram | **OpenAI Whisper API** (`whisper-1`) — within “open to suggestions”; replace `transcribe_audio()` for local Whisper or Deepgram |
| Translation: DeepL or Google | Both — `translation_engine`: `deepl` \| `google` |
| TTS: ElevenLabs | Yes |
| Chat: Kick WebSocket / chatroom | Yes — public Pusher feed + `GET …/channels/{slug}` for `chatroom_id` |
| OBS: local HTML | Yes — Flask-rendered templates |
| Python 3.10+ | Yes — see **Prerequisites** |

### Deliverables (verbatim brief)

| Deliverable | Status | Where |
|---|---|---|
| Python script or lightweight `.exe` | Met | `app.py`; optional **`build_exe.bat`** → `dist/StreamTranslate.exe` |
| Real-time microphone capture | Met | `audio_capture_loop` |
| Translated voice via virtual cable | Met | Any output device index (VB-Cable documented) |
| OBS Browser overlay (translated chat) | Met | `/overlay` + README **Setting Up OBS** |
| Simple `config.json` | Met | Auto-created defaults + **Configuration Reference** in this README |
| Basic README in English | Met | This file |

### Technical requirements (verbatim brief)

| Requirement | Status | Notes |
|---|---|---|
| Windows 10/11 | Met | Primary target |
| VB-Cable–style routing | Met | User selects output device in config / dashboard |
| Latency target under ~3 s | Best-effort | Prototype often **~2–6+ s** — see **Latency**; network + VAD stack |
| Natural ElevenLabs voice | Met | |
| No GUI required (CLI fine) | Exceeded | **Bonus** web dashboard on the same server |

### Out of scope (unchanged)

Multi-language, mobile, Kick **native** product integration, user-facing language selector — **not** implemented.

### Optional extension (Kick developer app)

**Kick Developer OAuth** (Client ID + Secret from the Kick developer portal): enables the **official API** path (e.g. **post** translated lines to chat, refreshable tokens). Configure `kick_oauth_enabled`, `kick_client_id`, `kick_client_secret`, matching `kick_redirect_uri`, then **Connect Kick account** on the dashboard. The **signed MVP brief** only required **read chat + overlay** (public Pusher — no OAuth); OAuth matches the client’s **additional** ask for authenticated / write-capable integration.

### Freelancer notes (brief)

Prototype / demonstration quality; modular sections in `app.py`; expandable architecture described under **Expanding the Project**.

---

## Building Windows .exe

1. Install dependencies: `pip install -r requirements.txt`
2. From this folder, either:
   - **Double-click** `build_exe.bat`, or
   - Run: `pip install pyinstaller` then `pyinstaller --noconfirm streamtranslate.spec`
3. Output: `dist/StreamTranslate.exe`
4. Copy **`config.json`** into `dist/` next to `StreamTranslate.exe` (or run once — a default `config.json` is created beside the exe if missing; fill in API keys).
5. Run `StreamTranslate.exe`, then open `http://localhost:<flask_port>` (default **5000**).

> **Note:** FFmpeg must still be on the user’s PATH for reliable MP3 decode. VB-Cable and OBS setup are unchanged.

---

## Setting Up OBS

1. In OBS, click `+` under Sources → **Browser**
2. Set URL to: `http://localhost:5000/overlay`
3. Set Width: **1920**, Height: **1080**
4. Check **Shutdown source when not visible** to save resources
5. Click OK — the overlay is transparent and will show translated chat + voice subtitles

### Route TTS Audio to OBS

1. Install [VB-Audio Virtual Cable](https://vb-audio.com/Cable)
2. In the dashboard Settings panel, select `CABLE Input (VB-Audio Virtual Cable)` as Output Device
3. In OBS, add an Audio Input Capture source → select `CABLE Output (VB-Audio Virtual Cable)`
4. The translated voice will now appear as a separate audio track in your stream

### Stable device names (optional, recommended for deployment)

Indices (`mic_device_index`, `output_device_index`) can change when you plug hardware in/out or update drivers. **Device name fields** use substring matching on the exact strings Windows exposes to PortAudio, so configs survive reboots better.

| Key | Role |
|-----|------|
| `mic_device_name` | Capture device for your **spoken Spanish** (input). |
| `output_device_name` | Where **ElevenLabs English TTS** is played — usually **VB-Cable “CABLE Input”** so OBS can listen from **CABLE Output**. |
| `streamer_monitoring_device` | Optional **second** playback: same TTS is played **again**, in sequence, to this output (e.g. real **headphones**) so you can hear lines while the stream takes the cable. |

**How matching works:** set each key to a **short, unique substring** of the device name (case-insensitive). You do **not** need the full string.

Examples that usually work:

- `CABLE Input` or `VB-Audio Virtual Cable` for the **TTS → OBS** path (pick a substring that matches **only** the cable **Input** row in the dump, not “Output”).
- `Wave Link Microphone` or `Elgato` for an Elgato mic line.
- `Headphones` or `USB Audio` for local monitoring — use a substring unique on **that** PC.

If several devices contain the same substring, the app picks the **longest** matching name and logs a warning. If nothing matches, it **falls back** to the numeric index fields (`mic_device_index`, `output_device_index`) and then to **smart defaults** / Windows defaults.

**Uncheck** “Use Windows default mic & speaker only” on the dashboard when you want name/index routing from Settings (or set `client_simple_defaults` to `false` in `config.json`).

**Capture exact strings for the client:** from the project folder, with the same venv as the app:

```bash
pip install sounddevice
python dump_devices.py
```

Copy the full console output (every `[index]` line) into email/Slack — no API keys involved. Optionally compare with the app’s own snapshot: start `python app.py` once and read the `── Resolved audio routing (on startup) ──` JSON block, or open `http://localhost:5000/api/diagnostics` and check the `audio_routing` object.

---

## API Keys — Where to Get Them

| Service | URL | Notes |
|---|---|---|
| OpenAI (Whisper) | https://platform.openai.com | `whisper-1` model used |
| ElevenLabs (TTS) | https://elevenlabs.io | Free tier: 10k chars/month |
| DeepL | https://www.deepl.com/pro-api | Free tier: 500k chars/month. Key ends in `:fx` |
| Google Cloud Translate | https://cloud.google.com/translate/docs/setup | Enable Cloud Translation API; set `translation_engine` to `google` |

---

## Configuration Reference

| Key | Default | Description |
|---|---|---|
| `openai_api_key` | — | OpenAI API key for Whisper STT |
| `elevenlabs_api_key` | — | ElevenLabs API key |
| `elevenlabs_voice_id` | Bella | Voice ID from your ElevenLabs account |
| `deepl_api_key` | — | DeepL API key (append `:fx` for free tier) |
| `google_translate_api_key` | — | If `translation_engine` is `google` |
| `kick_channel` | — | Kick.com channel name (lowercase) |
| `kick_chatroom_id` | null | Optional numeric chatroom id; if null, fetched from Kick’s public API |
| `kick_pusher_key` | (built-in default) | Kick’s Pusher app key (Kick may rotate this — update if WS shows “not in this cluster”) |
| `kick_pusher_cluster` | `us2` | Pusher cluster subdomain (e.g. `us2`, `eu`) |
| `kick_oauth_enabled` | false | Enable `/kick/oauth/login` and optional official chat POST |
| `kick_client_id` / `kick_client_secret` | — | Kick Developer app (never commit secrets) |
| `kick_redirect_uri` | see example | Must match redirect URL registered on the Kick app |
| `kick_oauth_scopes` | `chat:write channel:read user:read` | OAuth scopes |
| `kick_post_translated_to_chat` | false | If true, POST each translated chat line (spam risk) |
| `kick_post_chat_prefix` | `[EN] ` | Prefix on posted chat lines |
| `mic_device_index` | null | Microphone device index (null = system default) |
| `output_device_index` | null | Output device for TTS (set to VB-Cable index) |
| `vad_silence_seconds` | 1.2 | Seconds of silence before flushing audio segment |
| `sample_rate` | 16000 | Audio sample rate (Hz) |
| `whisper_model` | whisper-1 | OpenAI Whisper model |
| `translation_engine` | deepl | `deepl` or `google` |
| `tts_stability` | 0.5 | ElevenLabs voice stability (0–1) |
| `tts_similarity_boost` | 0.75 | ElevenLabs similarity boost (0–1) |
| `overlay_max_messages` | 8 | Max chat messages visible in OBS overlay |
| `overlay_message_ttl` | 12 | Seconds before a chat bubble fades |
| `flask_port` | 5000 | Dashboard/overlay port |
| `auto_start_chat_reader` | true | On app launch, start Kick chat reader if `kick_channel` is set |
| `auto_start_voice_translation` | true | On app launch, start mic/STT — set `mic_device_index` in `config.json` if Windows picks the wrong input |

---

## Architecture

```
Microphone Audio
      │
      ▼
VAD Chunker (sounddevice)
      │  ~0.5s chunks
      ▼
OpenAI Whisper API  →  Spanish transcript
      │
      ▼
DeepL API           →  English translation
      │
      ▼
ElevenLabs TTS API  →  MP3 audio bytes
      │
      ▼
VB-Audio Cable      →  OBS Audio Track


Kick.com WebSocket (Pusher)
      │  chat events
      ▼
DeepL API           →  Translated messages
      │
      ▼
SocketIO broadcast  →  OBS Browser Overlay
```

---

## Latency

The brief targets **about under 3 seconds** end-to-end. This build is a **prototype**: in the real world, **~2–6 seconds** (or more on slow networks) is normal because latency stacks **VAD wait + Whisper + translation + TTS + playback**.

Typical breakdown:
- Audio buffering/VAD: ~0.5–1.2s
- Whisper API: ~0.5–0.8s
- DeepL API: ~0.1s
- ElevenLabs TTS: ~0.5–1.0s
- **Often ~1.7–3.5s; can exceed 3s** when APIs or Wi‑Fi are slow

To reduce latency:
- Lower `vad_silence_seconds` (e.g. `0.8`) — may cut off words
- ElevenLabs `eleven_turbo_v2` model is already selected (lowest latency)

---

## Voice accuracy (read this before going live)

Whisper transcribes **whatever sound is captured on the selected input device**. It is **not** reading your mind — if the transcript is unrelated to what you said (e.g. lines from a **YouTube outro**), the usual causes are:

1. **Wrong input device** — **Stereo Mix**, **What U Hear**, or another **loopback** source records **desktop / browser audio**, not only your voice. In the dashboard, choose your **physical microphone** and save.
2. **Speaker bleed** — A video or stream playing on **speakers** can be picked up by the mic. For testing, use **headphones** or pause other audio.
3. **Room noise** — TV or another person talking can dominate the segment.

When **Voice Translation** starts, the server log prints **which microphone** is in use (name + index). If you see a **WARNING** about loopback, fix the device selection.

---

## Troubleshooting

**No audio output:**
- Check `output_device_index` in config — use the dashboard Devices list to find VB-Cable
- Ensure VB-Audio Virtual Cable is installed and `CABLE Input` is selected

**Whisper not transcribing:**
- Verify your OpenAI key is correct and has credits
- Check mic is not muted; try increasing microphone gain

**Whisper text is wrong / sounds like a YouTube video or desktop audio:**
- You are almost certainly capturing **loopback** or **speaker bleed** — see **Voice accuracy** above and check the log line **“microphone: …”** when translation starts.

**Chat not appearing:**
- Verify `kick_channel` is the exact lowercase channel name
- If the log shows **HTTP 403** when resolving the chatroom id: run **`pip install curl-cffi`** (included in `requirements.txt`) and restart — the app retries that fetch with a browser-like TLS stack. If it still fails, open `https://kick.com/api/v2/channels/YOUR_SLUG` in a browser, copy `chatroom.id` into **`kick_chatroom_id`** in `config.json`, restart
- If the log shows **“app key not in this cluster”** or **subscription_error**, update **`kick_pusher_key`** and **`kick_pusher_cluster`** (Kick changes these occasionally; community scripts often mirror current values)
- Kick WebSocket reconnects automatically after 5s if disconnected

**FFmpeg not found (MP3 playback error):**
- Install FFmpeg and ensure it's in your system PATH
- Or install via: `pip install ffmpeg-python` then download binary

---

## Expanding the Project

The codebase is intentionally modular:
- **STT**: Replace `transcribe_audio()` in `app.py` to swap Whisper for Deepgram
- **Translation**: Add engines in `translate_text()` — supports `deepl` or `google` via config
- **TTS**: Replace `text_to_speech()` to use a different voice provider
- **Chat**: Update `KICK_WS_URL` and subscription logic for other platforms

---

## License
MIT — free to use, modify, and distribute.
