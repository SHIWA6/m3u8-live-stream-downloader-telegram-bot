# 🏏 HLS Cricket Recorder & Instant Clipper Bot

> **VLC-speed parallel HLS recording + instant manual highlight clipping for Telegram.**  
> Built for cricket fans who want to capture **4s, 6s, and wickets** from live M3U8 streams without waiting hours for slow sequential FFmpeg downloads.

![Python](https://img.shields.io/badge/Python-3.10%2B-blue?logo=python&logoColor=white)
![Telegram Bot](https://img.shields.io/badge/Telegram-Bot%20API-26A5E4?logo=telegram&logoColor=white)
![FFmpeg](https://img.shields.io/badge/FFmpeg-Local%20Stream%20Copy-007808?logo=ffmpeg&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green)

---

## ✨ Why This Bot Exists

Standard HLS downloaders (`ffmpeg -i stream.m3u8`, `yt-dlp`) download `.ts` segments **sequentially** over a single connection. On free/shared live cricket relays, this drops speed to **0.03x–0.05x real-time** (16 seconds of video taking 7+ minutes).

**VLC plays the same stream smoothly because it fetches multiple segments concurrently.**  
This bot does the exact same thing:

- **Async Parallel HLS Engine** (`aiohttp` + `asyncio.Semaphore`) pulls `.ts` segments at **1x real-time or faster**.
- **Zero-download-overhead FFmpeg** — FFmpeg is **never** used to download the live stream; it only performs local stream-copy (`-c copy`) clipping and screenshot frame grabs.
- **Manual Highlight UI** — Simple `/time`, `/screenshot`, and `/clip` commands with interactive buttons (`▶️ Start`, `⏹ Stop`, `✂️ Clip`) to cut 4s, 6s, and wickets in seconds.

---

## 🚀 Key Features

| Feature | Description |
|---|---|
| ⚡ **Parallel Segment Downloader** | Downloads up to 12 HLS segments concurrently like VLC. Supports master playlists (auto-selects highest bandwidth). |
| 🎯 **Deterministic Timeline Indexing** | SQLite WAL-mode index maps every `.ts` segment to exact `cumulative_start_sec`, unaffected by out-of-order segment completion. |
| ✂️ **Instant Local Clipping** | Stream-copy (`-c copy`) via FFmpeg takes **1–3 seconds** for a 30–60s highlight clip. No re-encoding. |
| 📸 **Live Screenshot** | `/screenshot` grabs the latest frame from the newest local `.ts` segment (or falls back to live frame grab). |
| 🕒 **Live Recorder Clock** | `/time` displays current date, recording start date, and elapsed recorded time. |
| 💬 **Interactive Clip Table UI** | ASCII `CLIP TABLE` with inline buttons, plus direct `HH:MM:SS` message support. |
| 🛡️ **Storage Protection** | Rolling cleanup (`MAX_STORAGE_MB`) automatically deletes oldest segments so 24/7 recording never fills your disk. |
| 🔁 **Auto-Reconnect & Relay Fallback** | Exponential backoff on stream drops; optional Cloudflare Worker relay fallback for restricted networks. |
| 📦 **Telegram 50MB Limit Guard** | Detects clips over 50MB; either warns cleanly or auto-compresses with `libx264 ultrafast`. |
| 🔒 **Admin Lock** | Optional `ADMIN_USER_ID` so only you can control the bot. |

---

## 🏗️ Architecture

```text
                    ┌──────────────────────────────────────────┐
                    │        Live Cricket M3U8 Stream          │
                    └────────────────────┬─────────────────────┘
                                         │
                 ┌───────────────────────▼───────────────────────┐
                 │      Async Parallel HLS Recorder (aiohttp)    │
                 │  • Polls playlist every 1.2s                  │
                 │  • Semaphore(12) parallel .ts downloads       │
                 │  • Deduplicates URIs                          │
                 │  • Saves seg_000001.ts, seg_000002.ts ...     │
                 └───────────────┬───────────────────────────────┘
                                 │
                 ┌───────────────▼───────────────────────────────┐
                 │      SQLite WAL Index (recordings/index.db)   │
                 │  seq | filename | duration | cumulative_start │
                 └───────────────┬───────────────────────────────┘
                                 │
        ┌────────────────────────┼────────────────────────┐
        │                        │                        │
┌───────▼────────┐     ┌─────────▼─────────┐    ┌─────────▼─────────┐
│  /time         │     │  /screenshot      │    │  /clip            │
│  Elapsed clock │     │  Frame from .ts   │    │  Local FFmpeg     │
│                │     │  (or live grab)   │    │  stream-copy MP4  │
└────────────────┘     └───────────────────┘    └─────────┬─────────┘
                                                           │
                                                ┌──────────▼──────────┐
                                                │   Telegram Upload   │
                                                │   (Bot API / MP4)   │
                                                └─────────────────────┘
🖥️ Bot Commands & UI
1. /start
Displays available commands:

text
Allowed commands: /screenshot , /clip , /time
2. /time
Shows live recording status:

text
Recording — Date: 18-12-2026 (Start: 18-12-2026) —
Recorded Time: 01:22:54
3. /screenshot
Captures the latest frame from the most recent downloaded .ts segment and sends it as a photo.

4. /clip
Displays the CLIP TABLE and interactive buttons:

text
┌─────────────────────────┐
│       CLIP TABLE        │
│ Date: 18-12-2026        │
├───────────┬─────────────┤
│   Start   │    Stop     │
├───────────┼─────────────┤
│ 00:00:10  │  00:11:33   │
└───────────┴─────────────┘
Buttons:

▶️ Start (HH:MM:SS)

⏹ Stop (HH:MM:SS)

✂️ Clip

5. Direct Timestamp Flow
You don't even need to click buttons. Just send:

text
00:00:10
00:11:33
/clip
Then press ✂️ Clip — the bot cuts the exact range and sends clip_00-00-10_00-11-33.mp4.

6. /url <m3u8_link>
Hot-swaps the active stream URL, clears previous rolling segments/index, and restarts the recorder cleanly without restarting the Python process.

📦 Prerequisites
Python 3.10+

FFmpeg installed and available in system PATH

Telegram Bot Token from @BotFather

⚠️ Important: Never run the bot from a OneDrive-synced folder (e.g., OneDrive\Desktop). OneDrive constant sync + Windows Defender scanning locks .ts files while FFmpeg reads them, causing clipping and uploads to lag.
Use a local non-synced path like C:\m3u8_recordings or /opt/m3u8_recordings on Linux.

⚙️ Installation
Windows (Local Testing)
powershell
# 1. Clone or create project folder outside OneDrive
mkdir C:\M3u8_Bot
cd C:\M3u8_Bot

# 2. Create virtual environment
python -m venv venv
.\venv\Scripts\activate

# 3. Install dependencies
pip install python-telegram-bot==21.* aiohttp m3u8 python-dotenv

# 4. Ensure FFmpeg is installed
winget install Gyan.FFmpeg
# Restart terminal after FFmpeg install
Linux VPS (Ubuntu 22.04+ — Recommended for 24/7)
bash
sudo apt update && sudo apt install -y python3 python3-venv python3-pip ffmpeg
mkdir -p /opt/m3u8_bot && cd /opt/m3u8_bot
python3 -m venv venv && source venv/bin/activate
pip install python-telegram-bot==21.* aiohttp m3u8 python-dotenv
🔐 Configuration (.env)
Create a .env file in the project root:

env
# Telegram Bot Token (from @BotFather)
BOT_TOKEN=123456789:ABCdefYourFreshBotTokenHere

# Default live m3u8 URL (can also be changed later via /url command)
STREAM_URL=https://sxcce.dpdns.org/live/31670.m3u8

# Recording directory — KEEP OUTSIDE ONEDRIVE!
REC_DIR=C:\m3u8_recordings

# Parallel segment download concurrency (8-16 recommended)
CONCURRENCY=12

# Playlist poll interval in seconds
POLL_INTERVAL=1.2

# Maximum rolling storage in MB (oldest segments auto-deleted)
MAX_STORAGE_MB=2048

# Restrict bot to your Telegram numeric User ID (0 = open to anyone)
ADMIN_USER_ID=0

# Auto-compress clips that exceed Telegram 50MB Bot API limit
AUTO_COMPRESS_OVER_50MB=false

# Optional Cloudflare Worker relay fallback (only used on HTTP 401/403 or timeout)
# Set empty string "" to disable relay completely
RELAY_BASE=
▶️ Running the Bot
bash
python script.py
Open Telegram, send /start to your bot, then:

text
/time
/clip
00:00:10
00:11:33
/clip
Press ✂️ Clip and receive your highlight video.

🛠️ 24/7 Deployment on Linux VPS (systemd)
Create /etc/systemd/system/cricketbot.service:

ini
[Unit]
Description=Telegram HLS Cricket Recorder & Clipper Bot
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=ubuntu
WorkingDirectory=/opt/m3u8_bot
EnvironmentFile=/opt/m3u8_bot/.env
ExecStart=/opt/m3u8_bot/venv/bin/python /opt/m3u8_bot/script.py
Restart=always
RestartSec=5
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
Enable and start:

bash
sudo systemctl daemon-reload
sudo systemctl enable --now cricketbot
sudo systemctl status cricketbot
sudo journalctl -u cricketbot -f



.\venv\Scripts\Activate.ps1
py bot.py