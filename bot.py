import asyncio
import logging
import os
import re
import sqlite3
import tempfile
import time
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Set, Tuple
from urllib.parse import quote, urljoin

import aiohttp
import m3u8
from dotenv import load_dotenv
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

# ==============================================================================
# CONFIGURATION
# ==============================================================================
load_dotenv()

BOT_TOKEN: str = os.getenv("BOT_TOKEN", "").strip()
DEFAULT_STREAM_URL: str = os.getenv("STREAM_URL", "").strip()
REC_DIR: Path = Path(os.getenv("REC_DIR", "./recordings")).resolve()
CONCURRENCY: int = int(os.getenv("CONCURRENCY", "12"))
POLL_INTERVAL: float = float(os.getenv("POLL_INTERVAL", "1.2"))
MAX_STORAGE_MB: int = int(os.getenv("MAX_STORAGE_MB", "2048"))
ADMIN_USER_ID: int = int(os.getenv("ADMIN_USER_ID", "0"))
AUTO_COMPRESS_OVER_50MB: bool = os.getenv("AUTO_COMPRESS_OVER_50MB", "false").lower() == "true"

RELAY_BASE: str = os.getenv(
    "RELAY_BASE",
    "https://streamflix-relay.chrizmonsaji.workers.dev",
).rstrip("/")

DB_PATH: Path = REC_DIR / "index.db"
MAX_TELEGRAM_BYTES: int = 50 * 1024 * 1024  # 50 MB Telegram Bot API limit

BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "*/*",
    "Connection": "keep-alive",
}

TIME_RE = re.compile(r"^(\d{1,2}):(\d{2}):(\d{2})$")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s",
)
log = logging.getLogger("hls_bot")


# ==============================================================================
# TIME UTILITIES
# ==============================================================================
def fmt_hhmmss(seconds: Optional[float]) -> str:
    if seconds is None:
        return "--:--:--"
    total = max(0, int(seconds))
    h, rem = divmod(total, 3600)
    m, s = divmod(rem, 60)
    return f"{h:02d}:{m:02d}:{s:02d}"


def parse_hhmmss(text: str) -> Optional[int]:
    m = TIME_RE.match(text.strip())
    if not m:
        return None
    h, mi, s = int(m.group(1)), int(m.group(2)), int(m.group(3))
    if mi >= 60 or s >= 60:
        return None
    return h * 3600 + mi * 60 + s


# ==============================================================================
# SQLITE METADATA INDEX
# ==============================================================================
class SegmentIndex:
    def __init__(self, db_path: Path):
        self.db_path = db_path
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        return conn

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS segments (
                    seq INTEGER PRIMARY KEY,
                    filename TEXT NOT NULL,
                    url TEXT NOT NULL,
                    duration REAL NOT NULL,
                    cumulative_start_sec REAL NOT NULL,
                    downloaded_at REAL NOT NULL,
                    size_bytes INTEGER NOT NULL DEFAULT 0
                )
                """
            )
            conn.execute("CREATE INDEX IF NOT EXISTS idx_cum_start ON segments(cumulative_start_sec)")

    def add_segment(
        self,
        seq: int,
        filename: str,
        url: str,
        duration: float,
        cumulative_start_sec: float,
        downloaded_at: float,
        size_bytes: int,
    ) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO segments
                (seq, filename, url, duration, cumulative_start_sec, downloaded_at, size_bytes)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (seq, filename, url, duration, cumulative_start_sec, downloaded_at, size_bytes),
            )

    def get_last_state(self) -> Tuple[int, float]:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT seq, cumulative_start_sec, duration FROM segments ORDER BY seq DESC LIMIT 1"
            ).fetchone()
            if not row:
                return 0, 0.0
            return int(row["seq"]), float(row["cumulative_start_sec"]) + float(row["duration"])

    def get_latest_segment(self) -> Optional[sqlite3.Row]:
        with self._connect() as conn:
            return conn.execute("SELECT * FROM segments ORDER BY seq DESC LIMIT 1").fetchone()

    def get_segments_in_range(self, start_sec: float, stop_sec: float) -> List[sqlite3.Row]:
        with self._connect() as conn:
            return conn.execute(
                """
                SELECT * FROM segments
                WHERE (cumulative_start_sec + duration) > ?
                  AND cumulative_start_sec < ?
                ORDER BY seq ASC
                """,
                (start_sec, stop_sec),
            ).fetchall()

    def get_total_size_bytes(self) -> int:
        with self._connect() as conn:
            row = conn.execute("SELECT COALESCE(SUM(size_bytes), 0) AS total FROM segments").fetchone()
            return int(row["total"]) if row else 0

    def pop_oldest_segment(self) -> Optional[sqlite3.Row]:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM segments ORDER BY seq ASC LIMIT 1").fetchone()
            if row:
                conn.execute("DELETE FROM segments WHERE seq = ?", (row["seq"],))
            return row

    def clear(self) -> None:
        with self._connect() as conn:
            conn.execute("DELETE FROM segments")


# ==============================================================================
# ASYNC HLS RECORDER ENGINE
# ==============================================================================
class HLSRecorder:
    def __init__(self, stream_url: str, rec_dir: Path, concurrency: int = 12, poll_interval: float = 1.2):
        self.stream_url = stream_url
        self.resolved_media_url: Optional[str] = None
        self.use_relay: bool = False
        self.rec_dir = rec_dir
        self.rec_dir.mkdir(parents=True, exist_ok=True)
        self.concurrency = concurrency
        self.poll_interval = poll_interval

        self.index = SegmentIndex(DB_PATH)
        self.seen_uris: Set[str] = set()
        self.in_flight_uris: Set[str] = set()
        self.pending_order: Dict[str, asyncio.Task] = {}
        self.expected_cum_start: Dict[int, float] = {}
        self.seq_durations: Dict[int, float] = {}

        self.seq_counter, self.cumulative_sec = self.index.get_last_state()
        self.total_size_bytes: int = self.index.get_total_size_bytes()
        self._last_cleanup_ts: float = 0.0
        self.record_start_dt: datetime = datetime.now()

        self._stop_event = asyncio.Event()
        self._task: Optional[asyncio.Task] = None
        self._session: Optional[aiohttp.ClientSession] = None
        self._sem = asyncio.Semaphore(self.concurrency)
        self._state_lock = asyncio.Lock()

    def _wrap_url(self, url: str) -> str:
        if not self.use_relay or not RELAY_BASE or url.startswith(RELAY_BASE):
            return url
        return f"{RELAY_BASE}/?url={quote(url, safe='')}"

    def start(self) -> None:
        if self._task and not self._task.done():
            return
        self._stop_event.clear()
        self._task = asyncio.create_task(self._run_loop(), name="hls_recorder")
        log.info("HLS recorder background task started for %s", self.stream_url)

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        pending = list(self.pending_order.values())
        for t in pending:
            t.cancel()
        if pending:
            await asyncio.gather(*pending, return_exceptions=True)
        self.pending_order.clear()
        self.in_flight_uris.clear()
        if self._session and not self._session.closed:
            await self._session.close()
            self._session = None
        log.info("HLS recorder stopped.")

    async def update_url(self, new_url: str) -> None:
        await self.stop()
        async with self._state_lock:
            self.stream_url = new_url.strip()
            self.resolved_media_url = None
            self.use_relay = False
            self.seen_uris.clear()
            self.expected_cum_start.clear()
            self.seq_durations.clear()
            self.record_start_dt = datetime.now()
            self.seq_counter = 0
            self.cumulative_sec = 0.0
            self.total_size_bytes = 0
            await asyncio.to_thread(self.index.clear)
            for f in self.rec_dir.glob("seg_*.ts"):
                try:
                    await asyncio.to_thread(f.unlink)
                except OSError:
                    pass
        self.start()

    async def _get_session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            connector = aiohttp.TCPConnector(
                limit=self.concurrency * 2,
                keepalive_timeout=60,
                ttl_dns_cache=300,
                enable_cleanup_closed=True,
            )
            timeout = aiohttp.ClientTimeout(total=20, connect=8, sock_read=15)
            self._session = aiohttp.ClientSession(
                headers=BROWSER_HEADERS,
                connector=connector,
                timeout=timeout,
            )
        return self._session

    async def _fetch_text(self, url: str) -> str:
        session = await self._get_session()
        async with session.get(self._wrap_url(url)) as resp:
            if resp.status in (401, 403) and not self.use_relay and RELAY_BASE:
                log.warning("HTTP %d on direct playlist — switching to relay fallback", resp.status)
                self.use_relay = True
                return await self._fetch_text(url)
            if resp.status >= 400:
                raise aiohttp.ClientResponseError(
                    resp.request_info, resp.history, status=resp.status, message=f"HTTP {resp.status}"
                )
            return await resp.text()

    async def _resolve_media_playlist(self) -> Tuple[str, m3u8.M3U8]:
        target_url = self.resolved_media_url or self.stream_url
        text = await self._fetch_text(target_url)
        playlist = m3u8.loads(text, uri=target_url)

        if playlist.is_variant and playlist.playlists:
            best = max(playlist.playlists, key=lambda p: (p.stream_info.bandwidth or 0))
            best_url = urljoin(target_url, best.uri)
            self.resolved_media_url = best_url
            log.info(
                "Master playlist resolved -> highest bandwidth variant (%s bps): %s",
                best.stream_info.bandwidth,
                best_url,
            )
            text = await self._fetch_text(best_url)
            playlist = m3u8.loads(text, uri=best_url)
            return best_url, playlist

        return target_url, playlist

    async def _download_segment(self, seg_url: str, temp_path: Path) -> int:
        session = await self._get_session()
        last_err: Optional[Exception] = None
        for attempt in range(1, 4):
            try:
                async with self._sem:
                    async with session.get(self._wrap_url(seg_url)) as resp:
                        if resp.status in (401, 403) and not self.use_relay and RELAY_BASE:
                            log.warning("HTTP %d on direct segment — switching to relay fallback", resp.status)
                            self.use_relay = True
                            continue
                        if resp.status >= 400:
                            raise aiohttp.ClientResponseError(
                                resp.request_info, resp.history, status=resp.status, message=f"HTTP {resp.status}"
                            )
                        buf = bytearray()
                        async for chunk in resp.content.iter_chunked(64 * 1024):
                            if chunk:
                                buf.extend(chunk)
                        if not buf:
                            raise IOError("Downloaded 0-byte segment")
                        await asyncio.to_thread(temp_path.write_bytes, bytes(buf))
                        return len(buf)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                last_err = e
                if (
                    isinstance(e, (asyncio.TimeoutError, aiohttp.ClientConnectorError))
                    and not self.use_relay
                    and RELAY_BASE
                ):
                    log.warning("Timeout/connection error on direct segment — switching to relay fallback")
                    self.use_relay = True
                    continue
                if temp_path.exists():
                    try:
                        await asyncio.to_thread(temp_path.unlink)
                    except OSError:
                        pass
                if attempt < 3:
                    await asyncio.sleep(0.4 * attempt)
        raise last_err or RuntimeError("Segment download failed")

    async def _process_segment_task(self, seg_url: str, duration: float, seq: int) -> None:
        filename = f"seg_{seq:06d}.ts"
        final_path = self.rec_dir / filename
        temp_path = self.rec_dir / f".tmp_{seq:06d}.ts"
        try:
            t0 = time.perf_counter()
            size_bytes = await self._download_segment(seg_url, temp_path)
            dt = max(0.001, time.perf_counter() - t0)
            await asyncio.to_thread(temp_path.replace, final_path)

            mb = size_bytes / (1024 * 1024)
            log.info(
                "Saved %s [%s] | %.2f MB in %.2fs | %.2f MB/s | %.1fx realtime",
                filename,
                "relay" if self.use_relay else "direct",
                mb,
                dt,
                mb / dt,
                duration / dt,
            )

            async with self._state_lock:
                cum_start = self.expected_cum_start.pop(seq, self.cumulative_sec)
                self.seq_durations.pop(seq, None)
                self.total_size_bytes += size_bytes

            await asyncio.to_thread(
                self.index.add_segment,
                seq,
                filename,
                seg_url,
                duration,
                cum_start,
                time.time(),
                size_bytes,
            )

            now = time.monotonic()
            if self.total_size_bytes > MAX_STORAGE_MB * 1024 * 1024 and (now - self._last_cleanup_ts) > 15.0:
                self._last_cleanup_ts = now
                await self._enforce_storage_limit()
        except asyncio.CancelledError:
            if temp_path.exists():
                try:
                    await asyncio.to_thread(temp_path.unlink)
                except OSError:
                    pass
            raise
        except Exception as e:
            log.warning("Failed segment seq=%d: %r", seq, e)
        finally:
            self.in_flight_uris.discard(seg_url)
            self.pending_order.pop(seg_url, None)

    async def _enforce_storage_limit(self) -> None:
        max_bytes = MAX_STORAGE_MB * 1024 * 1024
        if max_bytes <= 0:
            return
        while self.total_size_bytes > max_bytes:
            oldest = await asyncio.to_thread(self.index.pop_oldest_segment)
            if not oldest:
                break
            self.total_size_bytes = max(0, self.total_size_bytes - int(oldest["size_bytes"]))
            old_path = self.rec_dir / oldest["filename"]
            if old_path.exists():
                try:
                    await asyncio.to_thread(old_path.unlink)
                except OSError:
                    pass

    async def _run_loop(self) -> None:
        backoff = 1.0
        while not self._stop_event.is_set():
            if not self.stream_url:
                await asyncio.sleep(2.0)
                continue
            try:
                base_url, playlist = await self._resolve_media_playlist()
                backoff = 1.0

                for seg in playlist.segments:
                    if not seg.uri:
                        continue
                    seg_url = urljoin(base_url, seg.uri)
                    if seg_url in self.seen_uris or seg_url in self.in_flight_uris:
                        continue

                    self.seen_uris.add(seg_url)
                    self.in_flight_uris.add(seg_url)
                    if len(self.seen_uris) > 5000:
                        self.seen_uris = set(list(self.seen_uris)[-2500:])

                    dur = float(seg.duration) if seg.duration else 2.0
                    async with self._state_lock:
                        self.seq_counter += 1
                        seq = self.seq_counter
                        self.expected_cum_start[seq] = self.cumulative_sec
                        self.cumulative_sec += dur
                        self.seq_durations[seq] = dur

                    self.pending_order[seg_url] = asyncio.create_task(
                        self._process_segment_task(seg_url, dur, seq)
                    )

                await asyncio.sleep(self.poll_interval)
            except asyncio.CancelledError:
                break
            except Exception as e:
                log.warning("Playlist poll error (%s). Reconnecting in %.1fs...", e, backoff)
                if backoff >= 4.0:
                    self.resolved_media_url = None
                await asyncio.sleep(backoff)
                backoff = min(backoff * 1.8, 30.0)


# ==============================================================================
# FFMPEG LOCAL POST-PROCESSING HELPERS
# ==============================================================================
async def run_ffmpeg(args: List[str], timeout: float = 60.0) -> Tuple[int, str, str]:
    proc = await asyncio.create_subprocess_exec(
        "ffmpeg",
        *args,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except asyncio.TimeoutError:
        proc.kill()
        await proc.wait()
        return -1, "", "FFmpeg command timed out"
    return proc.returncode or 0, stdout.decode(errors="ignore"), stderr.decode(errors="ignore")


async def capture_screenshot(recorder: HLSRecorder, output_path: Path) -> bool:
    latest = await asyncio.to_thread(recorder.index.get_latest_segment)
    if latest:
        seg_path = recorder.rec_dir / latest["filename"]
        if seg_path.exists():
            rc, _, err = await run_ffmpeg(
                ["-y", "-nostats", "-loglevel", "error", "-i", str(seg_path), "-frames:v", "1", "-q:v", "2", str(output_path)],
                timeout=15.0,
            )
            if rc == 0 and output_path.exists() and output_path.stat().st_size > 0:
                return True
            log.warning("Local screenshot failed: %s", err[-200:])

    target_url = recorder.resolved_media_url or recorder.stream_url
    if not target_url:
        return False
    rc, _, err = await run_ffmpeg(
        [
            "-y", "-nostats", "-loglevel", "error",
            "-user_agent", BROWSER_HEADERS["User-Agent"],
            "-i", recorder._wrap_url(target_url),
            "-frames:v", "1",
            "-q:v", "2",
            str(output_path),
        ],
        timeout=20.0,
    )
    if rc == 0 and output_path.exists() and output_path.stat().st_size > 0:
        return True
    log.warning("Fallback live screenshot failed: %s", err[-200:])
    return False


async def build_clip(
    recorder: HLSRecorder, start_sec: int, stop_sec: int
) -> Tuple[Optional[Path], Optional[str]]:
    segments = await asyncio.to_thread(
        recorder.index.get_segments_in_range, float(start_sec), float(stop_sec)
    )
    if not segments:
        return None, "No recorded segments found for that time range."

    existing_segments = [s for s in segments if (recorder.rec_dir / s["filename"]).exists()]
    if not existing_segments:
        return None, "Segment files for that range are no longer on disk (expired by rolling cleanup)."

    offset_sec = max(0.0, float(start_sec) - float(existing_segments[0]["cumulative_start_sec"]))
    duration_sec = float(stop_sec - start_sec)

    start_tag = fmt_hhmmss(start_sec).replace(":", "-")
    stop_tag = fmt_hhmmss(stop_sec).replace(":", "-")
    out_path = Path(tempfile.gettempdir()) / f"clip_{start_tag}_{stop_tag}_{int(time.time())}.mp4"
    concat_file = Path(tempfile.gettempdir()) / f"concat_{int(time.time() * 1000)}.txt"

    try:
        concat_lines = [
            f"file '{str((recorder.rec_dir / s['filename']).resolve()).replace(chr(39), chr(39) + chr(92) + chr(39) + chr(39))}'\n"
            for s in existing_segments
        ]
        await asyncio.to_thread(concat_file.write_text, "".join(concat_lines), "utf-8")

        rc, _, err = await run_ffmpeg(
            [
                "-y", "-nostats", "-loglevel", "error",
                "-ss", f"{offset_sec:.3f}",
                "-f", "concat", "-safe", "0",
                "-i", str(concat_file),
                "-t", f"{duration_sec:.3f}",
                "-c", "copy",
                "-avoid_negative_ts", "make_zero",
                "-movflags", "+faststart",
                str(out_path),
            ],
            timeout=60.0,
        )
        if rc != 0 or not out_path.exists() or out_path.stat().st_size == 0:
            log.error("FFmpeg clip failed: %s", err[-400:])
            return None, "FFmpeg failed while creating the clip."

        if out_path.stat().st_size > MAX_TELEGRAM_BYTES:
            if not AUTO_COMPRESS_OVER_50MB:
                size_mb = out_path.stat().st_size / (1024 * 1024)
                out_path.unlink(missing_ok=True)
                return None, f"Clip is {size_mb:.1f} MB (exceeds Telegram Bot API 50 MB limit). Pick a shorter range."
            comp_path = out_path.with_name(f"comp_{out_path.name}")
            rc2, _, _ = await run_ffmpeg(
                [
                    "-y", "-nostats", "-loglevel", "error",
                    "-i", str(out_path),
                    "-c:v", "libx264", "-preset", "ultrafast", "-crf", "28",
                    "-c:a", "aac", "-b:a", "96k",
                    "-movflags", "+faststart",
                    str(comp_path),
                ],
                timeout=300.0,
            )
            out_path.unlink(missing_ok=True)
            if rc2 != 0 or not comp_path.exists() or comp_path.stat().st_size > MAX_TELEGRAM_BYTES:
                comp_path.unlink(missing_ok=True)
                return None, "Compressed clip still exceeds Telegram's 50 MB limit. Pick a shorter range."
            out_path = comp_path

        return out_path, None
    finally:
        concat_file.unlink(missing_ok=True)


# ==============================================================================
# TELEGRAM BOT STATE & UI
# ==============================================================================
clip_lock = asyncio.Lock()
user_clip_state: Dict[int, Dict[str, Optional[object]]] = {}


def get_user_state(chat_id: int) -> Dict[str, Optional[object]]:
    if chat_id not in user_clip_state:
        user_clip_state[chat_id] = {"start": None, "stop": None, "awaiting": None}
    return user_clip_state[chat_id]


def is_authorized(update: Update) -> bool:
    if ADMIN_USER_ID == 0:
        return True
    user = update.effective_user
    return user is not None and user.id == ADMIN_USER_ID


def render_clip_table(start_sec: Optional[int], stop_sec: Optional[int]) -> str:
    return (
        "```\n"
        "+-------+----------+\n"
        "| FIELD |   TIME   |\n"
        "+-------+----------+\n"
        f"| Start | {fmt_hhmmss(start_sec)} |\n"
        f"| Stop  | {fmt_hhmmss(stop_sec)} |\n"
        "+-------+----------+\n"
        "```"
    )


def build_clip_keyboard(start_sec: Optional[int], stop_sec: Optional[int]) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton(f"▶️ Start ({fmt_hhmmss(start_sec)})", callback_data="btn_start"),
                InlineKeyboardButton(f"⏹ Stop ({fmt_hhmmss(stop_sec)})", callback_data="btn_stop"),
            ],
            [InlineKeyboardButton("✂️ Clip", callback_data="btn_clip")],
        ]
    )


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_authorized(update):
        return
    await update.message.reply_text("Allowed commands: /screenshot , /clip , /time")


async def cmd_url(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_authorized(update):
        return
    if not context.args:
        await update.message.reply_text("Usage: /url <m3u8_url>")
        return
    new_url = context.args[0].strip()
    recorder: HLSRecorder = context.application.bot_data["recorder"]
    await update.message.reply_text("Updating stream URL and restarting recorder...")
    await recorder.update_url(new_url)
    await update.message.reply_text(f"Recorder restarted.\nActive URL: {new_url}")


async def cmd_time(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_authorized(update):
        return
    recorder: HLSRecorder = context.application.bot_data["recorder"]
    now_str = datetime.now().strftime("%d-%m-%Y")
    start_str = recorder.record_start_dt.strftime("%d-%m-%Y")
    await update.message.reply_text(
        f"Recording — Date: {now_str} (Start: {start_str}) —\n"
        f"Recorded Time: {fmt_hhmmss(recorder.cumulative_sec)}"
    )


async def cmd_screenshot(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_authorized(update):
        return
    recorder: HLSRecorder = context.application.bot_data["recorder"]
    status = await update.message.reply_text("Capturing screenshot...")
    shot_path = Path(tempfile.gettempdir()) / f"shot_{int(time.time() * 1000)}.jpg"
    try:
        if not await capture_screenshot(recorder, shot_path):
            await status.edit_text("Failed to capture screenshot. No segment available yet.")
            return
        with open(shot_path, "rb") as photo:
            await update.message.reply_photo(photo=photo)
        await status.delete()
    finally:
        shot_path.unlink(missing_ok=True)


async def cmd_clip(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_authorized(update):
        return
    async with clip_lock:
        state = get_user_state(update.effective_chat.id)
        s_val, e_val = state["start"], state["stop"]
    await update.message.reply_text(
        render_clip_table(s_val, e_val),
        parse_mode=ParseMode.MARKDOWN_V2,
        reply_markup=build_clip_keyboard(s_val, e_val),
    )


async def execute_clip_for_chat(
    chat_id: int, message_obj, context: ContextTypes.DEFAULT_TYPE
) -> None:
    recorder: HLSRecorder = context.application.bot_data["recorder"]
    async with clip_lock:
        state = get_user_state(chat_id)
        start_sec, stop_sec = state["start"], state["stop"]

    if start_sec is None or stop_sec is None:
        await message_obj.reply_text("Please set both Start and Stop times (HH:MM:SS) first.")
        return
    if stop_sec <= start_sec:
        await message_obj.reply_text("Stop time must be greater than Start time.")
        return

    status = await message_obj.reply_text(
        f"Clipping {fmt_hhmmss(start_sec)} → {fmt_hhmmss(stop_sec)}..."
    )
    clip_path, err = await build_clip(recorder, start_sec, stop_sec)
    if err or not clip_path:
        await status.edit_text(err or "Failed to generate clip.")
        return

    try:
        with open(clip_path, "rb") as vid:
            await message_obj.reply_video(
                video=vid,
                caption=f"Clip: {fmt_hhmmss(start_sec)} → {fmt_hhmmss(stop_sec)}",
                supports_streaming=True,
                write_timeout=300,
                read_timeout=300,
                connect_timeout=60,
            )
        await status.delete()
    finally:
        clip_path.unlink(missing_ok=True)


async def on_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_authorized(update):
        return
    query = update.callback_query
    await query.answer()
    chat_id = update.effective_chat.id

    if query.data == "btn_start":
        async with clip_lock:
            get_user_state(chat_id)["awaiting"] = "start"
        await query.message.reply_text("Send Start time as HH:MM:SS")
    elif query.data == "btn_stop":
        async with clip_lock:
            get_user_state(chat_id)["awaiting"] = "stop"
        await query.message.reply_text("Send Stop time as HH:MM:SS")
    elif query.data == "btn_clip":
        await execute_clip_for_chat(chat_id, query.message, context)


async def on_text_timestamp(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_authorized(update):
        return
    secs = parse_hhmmss((update.message.text or "").strip())
    if secs is None:
        return

    chat_id = update.effective_chat.id
    formatted = fmt_hhmmss(secs)
    async with clip_lock:
        state = get_user_state(chat_id)
        awaiting = state["awaiting"]

        if awaiting == "start":
            state["start"] = secs
            state["awaiting"] = None
            await update.message.reply_text(f"Start set: {formatted}")
            return
        if awaiting == "stop":
            if state["start"] is not None and secs <= state["start"]:
                await update.message.reply_text("Stop time must be greater than Start time.")
                return
            state["stop"] = secs
            state["awaiting"] = None
            await update.message.reply_text(f"Stop set: {formatted}")
            return

        if state["start"] is None or (state["start"] is not None and state["stop"] is not None):
            state["start"] = secs
            state["stop"] = None
            await update.message.reply_text(f"Start set: {formatted}")
        else:
            if secs <= state["start"]:
                await update.message.reply_text("Stop time must be greater than Start time.")
                return
            state["stop"] = secs
            await update.message.reply_text(f"Stop set: {formatted}")


# ==============================================================================
# LIFECYCLE
# ==============================================================================
async def post_init(application: Application) -> None:
    recorder = HLSRecorder(
        stream_url=DEFAULT_STREAM_URL,
        rec_dir=REC_DIR,
        concurrency=CONCURRENCY,
        poll_interval=POLL_INTERVAL,
    )
    application.bot_data["recorder"] = recorder
    recorder.start()


async def post_shutdown(application: Application) -> None:
    recorder: Optional[HLSRecorder] = application.bot_data.get("recorder")
    if recorder:
        await recorder.stop()


def main() -> None:
    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN is missing in environment / .env")

    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .read_timeout(120)
        .write_timeout(180)
        .connect_timeout(30)
        .pool_timeout(30)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )

    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("url", cmd_url))
    app.add_handler(CommandHandler("time", cmd_time))
    app.add_handler(CommandHandler("screenshot", cmd_screenshot))
    app.add_handler(CommandHandler("clip", cmd_clip))
    app.add_handler(CallbackQueryHandler(on_callback))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text_timestamp))

    log.info("Starting Telegram bot (direct polling to api.telegram.org)...")
    app.run_polling(drop_pending_updates=True)


if __name__ == "__main__":
    main()