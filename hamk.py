#!/usr/bin/env python3
"""
Telegram Channel Transfer Bot — PREMIUM UI + LIVE PROGRESS + PARALLEL DOWNLOAD

⚙️  Transfer logic: unchanged except _download_to_memory (parallelised)
🎨  UI: small-caps + live dashboard with real-time progress
⚡  Speed: 8 parallel MTProto connections per file + 1 MB requests + cryptg
"""

import asyncio
import gc
import html
import io
import logging
import os
import re
import sqlite3
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Optional, List

from dotenv import load_dotenv
load_dotenv()

from telethon import TelegramClient
from telethon.errors import (
    FloodWaitError,
    SessionPasswordNeededError,
    PhoneCodeInvalidError,
    PhoneCodeExpiredError,
    FileReferenceExpiredError,
)
from telethon.sessions import StringSession
from telethon.tl.types import (
    Channel, Chat, User, PeerChannel,
    DocumentAttributeFilename, DocumentAttributeVideo, DocumentAttributeAudio,
)
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    Application, CommandHandler, CallbackQueryHandler,
    MessageHandler, filters, ContextTypes,
)

# ============================================================
# CONFIG
# ============================================================
API_ID = int(os.environ.get("TELEGRAM_API_ID", "0"))
API_HASH = os.environ.get("TELEGRAM_API_HASH", "")
BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
ALLOWED_USER_IDS = {
    int(x) for x in os.environ.get("ALLOWED_USER_IDS", "").split(",") if x.strip().isdigit()
}
DB_PATH = os.environ.get("DB_PATH", "transfer_bot.db")
MAX_FILE_MB = int(os.environ.get("MAX_FILE_MB", "0"))
MAX_FILE_BYTES = MAX_FILE_MB * 1024 * 1024 if MAX_FILE_MB > 0 else None
MAX_WORKERS = int(os.environ.get("MAX_WORKERS", "3"))

# Parallel download tuning
DL_CONNECTIONS = int(os.environ.get("DL_CONNECTIONS", "8"))   # per file
DL_PART_SIZE = 1024 * 1024                                    # 1 MB MTProto max
DL_PARALLEL_THRESHOLD = 4 * 1024 * 1024                       # 4 MB

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
)
log = logging.getLogger("transfer-bot")


# ============================================================
# SMALL CAPS
# ============================================================
_SMALL_CAPS = {
    'a': 'ᴀ', 'b': 'ʙ', 'c': 'ᴄ', 'd': 'ᴅ', 'e': 'ᴇ', 'f': 'ꜰ', 'g': 'ɢ',
    'h': 'ʜ', 'i': 'ɪ', 'j': 'ᴊ', 'k': 'ᴋ', 'l': 'ʟ', 'm': 'ᴍ', 'n': 'ɴ',
    'o': 'ᴏ', 'p': 'ᴘ', 'q': 'ǫ', 'r': 'ʀ', 's': 's', 't': 'ᴛ', 'u': 'ᴜ',
    'v': 'ᴠ', 'w': 'ᴡ', 'x': 'x', 'y': 'ʏ', 'z': 'ᴢ',
}

def sc(text: str) -> str:
    return ''.join(_SMALL_CAPS.get(c.lower(), c) for c in str(text))


# ============================================================
# DATABASE — UNCHANGED
# ============================================================
class Database:
    def __init__(self, path: str):
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        self._lock = asyncio.Lock()
        self.conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                session_string TEXT,
                phone TEXT,
                authorized INTEGER DEFAULT 0,
                created_at TEXT
            );
            CREATE TABLE IF NOT EXISTS jobs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER,
                source_id TEXT,
                source_title TEXT,
                dest_id TEXT,
                dest_title TEXT,
                status TEXT DEFAULT 'running',
                created_at TEXT
            );
            CREATE TABLE IF NOT EXISTS checkpoints (
                job_id INTEGER,
                source_msg_id INTEGER,
                status TEXT,
                error TEXT,
                PRIMARY KEY (job_id, source_msg_id)
            );
            CREATE TABLE IF NOT EXISTS failed (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                job_id INTEGER,
                source_msg_id INTEGER,
                error TEXT,
                created_at TEXT
            );
            """
        )
        self.conn.commit()

    async def save_user(self, uid, session, phone=""):
        async with self._lock:
            self.conn.execute(
                "INSERT INTO users(user_id, session_string, phone, authorized, created_at) "
                "VALUES(?,?,?,1,?) ON CONFLICT(user_id) DO UPDATE SET "
                "session_string=excluded.session_string, phone=excluded.phone, authorized=1",
                (uid, session, phone, datetime.now(timezone.utc).isoformat()),
            )
            self.conn.commit()

    async def get_session(self, uid):
        async with self._lock:
            r = self.conn.execute(
                "SELECT session_string FROM users WHERE user_id=? AND authorized=1", (uid,)
            ).fetchone()
            return r["session_string"] if r else None

    async def logout(self, uid):
        async with self._lock:
            self.conn.execute(
                "UPDATE users SET authorized=0, session_string=NULL WHERE user_id=?", (uid,)
            )
            self.conn.commit()

    async def create_job(self, uid, src_id, src_title, dst_id, dst_title):
        async with self._lock:
            cur = self.conn.execute(
                "INSERT INTO jobs(user_id, source_id, source_title, dest_id, dest_title, created_at) "
                "VALUES(?,?,?,?,?,?)",
                (uid, str(src_id), src_title, str(dst_id), dst_title,
                 datetime.now(timezone.utc).isoformat()),
            )
            self.conn.commit()
            return cur.lastrowid

    async def set_job_status(self, job_id, status):
        async with self._lock:
            self.conn.execute("UPDATE jobs SET status=? WHERE id=?", (status, job_id))
            self.conn.commit()

    async def active_job(self, uid):
        async with self._lock:
            return self.conn.execute(
                "SELECT * FROM jobs WHERE user_id=? AND status IN ('running','paused') "
                "ORDER BY id DESC LIMIT 1", (uid,),
            ).fetchone()

    async def is_done(self, job_id, msg_id):
        async with self._lock:
            return self.conn.execute(
                "SELECT 1 FROM checkpoints WHERE job_id=? AND source_msg_id=? AND status='done'",
                (job_id, msg_id),
            ).fetchone() is not None

    async def mark_done(self, job_id, msg_id):
        async with self._lock:
            self.conn.execute(
                "INSERT INTO checkpoints(job_id, source_msg_id, status) VALUES(?,?,'done') "
                "ON CONFLICT(job_id, source_msg_id) DO UPDATE SET status='done'",
                (job_id, msg_id),
            )
            self.conn.commit()

    async def mark_failed(self, job_id, msg_id, err):
        async with self._lock:
            self.conn.execute(
                "INSERT INTO checkpoints(job_id, source_msg_id, status, error) VALUES(?,?,'failed',?) "
                "ON CONFLICT(job_id, source_msg_id) DO UPDATE SET status='failed', error=excluded.error",
                (job_id, msg_id, err[:500]),
            )
            self.conn.execute(
                "INSERT INTO failed(job_id, source_msg_id, error, created_at) VALUES(?,?,?,?)",
                (job_id, msg_id, err[:500], datetime.now(timezone.utc).isoformat()),
            )
            self.conn.commit()

    async def counters(self, job_id):
        async with self._lock:
            done = self.conn.execute(
                "SELECT COUNT(*) c FROM checkpoints WHERE job_id=? AND status='done'", (job_id,)
            ).fetchone()["c"]
            failed = self.conn.execute(
                "SELECT COUNT(*) c FROM checkpoints WHERE job_id=? AND status='failed'", (job_id,)
            ).fetchone()["c"]
            return done, failed


db = Database(DB_PATH)


# ============================================================
# USER SESSIONS — UNCHANGED
# ============================================================
class UserSessions:
    def __init__(self):
        self.clients = {}
        self.lock = asyncio.Lock()

    async def get(self, uid):
        async with self.lock:
            if uid in self.clients:
                c = self.clients[uid]
                if c.is_connected():
                    return c
                try:
                    await c.disconnect()
                except Exception:
                    pass
                self.clients.pop(uid, None)
            s = await db.get_session(uid)
            if not s:
                return None
            try:
                c = TelegramClient(StringSession(s), API_ID, API_HASH)
                await c.connect()
                if not await c.is_user_authorized():
                    await c.disconnect()
                    await db.logout(uid)
                    return None
                self.clients[uid] = c
                return c
            except Exception as e:
                log.error("Session restore failed for %s: %s", uid, e)
                return None

    async def new_login_client(self, uid):
        async with self.lock:
            old = self.clients.pop(uid, None)
            if old:
                try:
                    await old.disconnect()
                except Exception:
                    pass
            c = TelegramClient(StringSession(), API_ID, API_HASH)
            await c.connect()
            self.clients[uid] = c
            return c

    async def save(self, uid, phone=""):
        c = self.clients.get(uid)
        if c:
            await db.save_user(uid, c.session.save(), phone)

    async def drop(self, uid):
        async with self.lock:
            c = self.clients.pop(uid, None)
            if c:
                try:
                    await c.disconnect()
                except Exception:
                    pass


user_sessions = UserSessions()
pending_login = {}


# ============================================================
# ENTITY HELPERS — UNCHANGED
# ============================================================
async def _resolve_entity(client, text):
    text = text.strip().rstrip("/")
    for prefix in ("https://t.me/", "http://t.me/", "t.me/",
                   "https://telegram.me/", "http://telegram.me/", "telegram.me/"):
        if text.startswith(prefix):
            text = text[len(prefix):]
            break
    if text.startswith("@"):
        text = text[1:]
    attempts = []
    if text and not re.fullmatch(r"-?\d+", text):
        attempts.append(("username", lambda: client.get_entity(text)))
    if re.fullmatch(r"-?\d+", text):
        attempts.append(("int", lambda: client.get_entity(int(text))))
        if re.fullmatch(r"\d+", text):
            attempts.append(("PeerChannel", lambda: client.get_entity(PeerChannel(int(text)))))
    if not attempts or attempts[0][0] != "username":
        attempts.append(("username_fallback", lambda: client.get_entity(text)))
    last_err = None
    for name, fn in attempts:
        try:
            entity = await fn()
            if entity is not None:
                return entity
        except Exception as e:
            last_err = e
    raise ValueError(f"Cannot resolve '{text}'. Last error: {last_err}")


def _db_id(entity):
    if isinstance(entity, Channel):
        return f"-100{entity.id}"
    if isinstance(entity, Chat):
        return f"-{entity.id}"
    if isinstance(entity, User):
        return str(entity.id)
    return str(getattr(entity, "id", "0"))


def _title(entity):
    return (getattr(entity, "title", None)
            or getattr(entity, "first_name", None)
            or str(getattr(entity, "id", "?")))


# ============================================================
# MEDIA HELPERS
# ============================================================
def _guess_filename(msg):
    if msg.photo:
        return f"photo_{msg.id}.jpg"
    if msg.document:
        for attr in (msg.document.attributes or []):
            if isinstance(attr, DocumentAttributeFilename):
                return attr.file_name
        mime = (msg.document.mime_type or "").lower()
        ext = {
            "image/jpeg": ".jpg", "image/png": ".png",
            "image/webp": ".webp", "image/gif": ".gif",
            "video/mp4": ".mp4", "video/webm": ".webm",
            "audio/mpeg": ".mp3", "audio/ogg": ".ogg",
            "application/pdf": ".pdf", "application/zip": ".zip",
        }.get(mime, ".bin")
        return f"file_{msg.id}{ext}"
    return f"file_{msg.id}"


def _media_kind(msg):
    if msg.photo:  return "photo"
    if msg.sticker: return "sticker"
    if msg.gif:     return "gif"
    if msg.video:   return "video"
    if msg.voice:   return "voice"
    if msg.audio:   return "audio"
    if msg.document: return "document"
    return "document"


def _media_size(msg):
    if msg.document and msg.document.size:
        return msg.document.size
    if msg.photo:
        try:
            return max(s.size for s in msg.photo.sizes if hasattr(s, "size"))
        except Exception:
            return 0
    return 0


async def _fetch_fresh_message(client, msg):
    try:
        fresh = await client.get_messages(msg.peer_id, ids=msg.id, limit=1)
        if fresh:
            return fresh
    except Exception as e:
        log.debug("Refetch failed for msg %s: %s", msg.id, e)
    return msg


# ============================================================
# 🚀 PARALLEL DOWNLOAD — THIS IS THE SPEED FIX
# ============================================================
async def _download_to_memory(client, msg, job=None) -> io.BytesIO:
    """
    Download media to RAM at MAXIMUM speed.

    For files >= 4 MB: splits into N parallel ranges and downloads them
    concurrently over N MTProto connections (like aria2/IDM).
    For files <  4 MB: single-stream (parallel overhead not worth it).
    """
    msg = await _fetch_fresh_message(client, msg)
    file_size = _media_size(msg)

    # Enforce size cap early
    if MAX_FILE_BYTES and file_size and file_size > MAX_FILE_BYTES:
        raise RuntimeError(
            f"File ({file_size/1024/1024:.1f} MB) exceeds MAX_FILE_MB={MAX_FILE_MB}"
        )

    # ---------- SMALL FILE / UNKNOWN SIZE ----------
    if not file_size or file_size < DL_PARALLEL_THRESHOLD:
        bio = io.BytesIO()
        try:
            async for chunk in client.iter_download(
                msg.media, request_size=DL_PART_SIZE,
            ):
                bio.write(chunk)
                if MAX_FILE_BYTES and bio.tell() > MAX_FILE_BYTES:
                    raise RuntimeError(
                        f"File exceeds MAX_FILE_MB={MAX_FILE_MB}. Set MAX_FILE_MB=0."
                    )
                if job and job.live and msg.id:
                    job.live.update_active(msg.id, current=bio.tell())
            if bio.tell() == 0:
                raise RuntimeError("Download returned 0 bytes — protected/inaccessible.")
            bio.seek(0)
            return bio
        except FileReferenceExpiredError:
            bio.close()
            raise
        except Exception:
            bio.close()
            raise

    # ---------- LARGE FILE: PARALLEL ----------
    async def _parallel_download():
        try:
            buffer = io.BytesIO(b"\x00" * file_size)
        except MemoryError:
            log.error("Not enough RAM for %.1f MB buffer — sequential fallback",
                      file_size/1024/1024)
            bio = io.BytesIO()
            async for chunk in client.iter_download(msg.media, request_size=DL_PART_SIZE):
                bio.write(chunk)
            bio.seek(0)
            return bio

        lock = asyncio.Lock()
        state = {"downloaded": 0}
        last_report = [0.0]

        async def download_range(start, length):
            pos = start
            async for chunk in client.iter_download(
                msg.media,
                offset=start,
                limit=length,
                request_size=DL_PART_SIZE,
                chunk_size=DL_PART_SIZE,
                file_size=file_size,
            ):
                async with lock:
                    buffer.seek(pos)
                    buffer.write(chunk)
                    pos += len(chunk)
                    state["downloaded"] += len(chunk)
                    if job and job.live and msg.id:
                        now = time.time()
                        if now - last_report[0] >= 0.4:
                            job.live.update_active(
                                msg.id, current=state["downloaded"],
                            )
                            last_report[0] = now

        base = file_size // DL_CONNECTIONS
        ranges = []
        for i in range(DL_CONNECTIONS):
            start = i * base
            if start >= file_size:
                break
            length = file_size - start if i == DL_CONNECTIONS - 1 else base
            ranges.append((start, length))

        await asyncio.gather(*[download_range(s, l) for s, l in ranges])
        buffer.seek(0)
        return buffer

    try:
        return await _parallel_download()
    except FileReferenceExpiredError:
        log.warning("File reference expired for msg %s — refetching + retrying", msg.id)
        msg = await _fetch_fresh_message(client, msg)
        return await _parallel_download()
    except Exception as e:
        log.error("Parallel download failed for msg %s: %s — retrying once", msg.id, e)
        msg = await _fetch_fresh_message(client, msg)
        return await _parallel_download()


# ============================================================
# UPLOAD — UNCHANGED
# ============================================================
async def _upload_from_memory(
    client, dest_entity, bio, filename, caption, kind, msg=None, job=None, msg_id=None,
):
    bio.name = filename
    cap = (caption or "")[:1024] or None
    kwargs = {}
    if kind == "photo":
        kwargs["force_document"] = False
    elif kind == "video":
        kwargs["force_document"] = False
        kwargs["supports_streaming"] = True
        if msg and msg.document:
            for attr in msg.document.attributes:
                if isinstance(attr, DocumentAttributeVideo):
                    kwargs["duration"] = attr.duration
                    kwargs["w"] = attr.w
                    kwargs["h"] = attr.h
                    break
    elif kind == "audio":
        kwargs["force_document"] = False
        if msg and msg.document:
            for attr in msg.document.attributes:
                if isinstance(attr, DocumentAttributeAudio):
                    kwargs["duration"] = attr.duration
                    kwargs["title"] = getattr(attr, "title", None)
                    kwargs["performer"] = getattr(attr, "performer", None)
                    break
    elif kind == "voice":
        kwargs["force_document"] = False
        kwargs["voice_note"] = True
    elif kind == "gif":
        kwargs["force_document"] = False
    elif kind == "sticker":
        kwargs["force_document"] = False
        kwargs["attributes"] = []
    else:
        kwargs["force_document"] = True

    if job and job.live and msg_id is not None:
        last = [0.0]
        def cb(current, total):
            now = time.time()
            if now - last[0] >= 0.4:
                job.live.update_active(msg_id, current=current, phase="upload")
                last[0] = now
        kwargs["progress_callback"] = cb

    await client.send_file(dest_entity, file=bio, caption=cap, **kwargs)


# ============================================================
# LIVE DASHBOARD — UNCHANGED
# ============================================================
class LiveDashboard:
    def __init__(self, bot, chat_id, job_ref):
        self.bot = bot
        self.chat_id = chat_id
        self.job = job_ref
        self.message_id = None
        self.active = {}
        self.recent_failures = []
        self.recent_done = []
        self.lock = asyncio.Lock()
        self.task = None
        self._stopped = False
        self._final_status = "running"

    async def start(self):
        try:
            msg = await self.bot.send_message(self.chat_id, sc("⚡ starting transfer…"))
            self.message_id = msg.message_id
            self.task = asyncio.create_task(self._refresh_loop())
        except Exception as e:
            log.warning("Live dashboard could not start: %s", e)
            self.message_id = None

    async def stop(self, final_status="running"):
        self._final_status = final_status
        self._stopped = True
        if self.task:
            try:
                self.task.cancel()
                await self.task
            except (asyncio.CancelledError, Exception):
                pass
        if self.message_id:
            try:
                await self._refresh()
            except Exception:
                pass

    def add_active(self, msg_id, kind, filename, size):
        self.active[msg_id] = {
            "kind": kind, "filename": filename, "size": size,
            "phase": "download", "current": 0, "start": time.time(),
        }

    def update_active(self, msg_id, **kwargs):
        if msg_id in self.active:
            self.active[msg_id].update(kwargs)

    def finish_active(self, msg_id, success, error=""):
        info = self.active.pop(msg_id, None)
        if not info:
            return
        elapsed = time.time() - info.get("start", time.time())
        if success:
            self.recent_done.append({"msg_id": msg_id,
                                     "filename": info.get("filename", "?"),
                                     "size": info.get("size", 0), "elapsed": elapsed})
            self.recent_done = self.recent_done[-3:]
        else:
            self.recent_failures.append({"msg_id": msg_id,
                                         "filename": info.get("filename", "?"),
                                         "error": str(error)[:120]})
            self.recent_failures = self.recent_failures[-3:]

    async def _refresh_loop(self):
        while not self._stopped:
            try:
                await asyncio.sleep(2)
                await self._refresh()
            except asyncio.CancelledError:
                return
            except Exception:
                pass

    async def _refresh(self):
        async with self.lock:
            if not self.message_id:
                return
            try:
                await self.bot.edit_message_text(
                    self._build_text(), chat_id=self.chat_id,
                    message_id=self.message_id, parse_mode="HTML",
                )
            except Exception as e:
                log.debug("Dashboard edit failed: %s", e)

    def _build_text(self):
        job = self.job
        total = job.total_estimate
        done = job.done
        failed = job.failed
        pct = min(100, int((done + failed) / total * 100)) if total else 0
        bl = 20
        f = max(0, min(bl, int(bl * pct / 100)))
        bar = "▰" * f + "▱" * (bl - f)

        if self._final_status == "completed":
            header = f"✅  <b>{sc('TRANSFER COMPLETE')}</b>"
        elif self._final_status == "failed":
            header = f"❌  <b>{sc('TRANSFER FAILED')}</b>"
        elif self._final_status == "cancelled":
            header = f"🛑  <b>{sc('TRANSFER CANCELLED')}</b>"
        elif job.state == JobState.PAUSED:
            header = f"⏸️  <b>{sc('TRANSFER PAUSED')}</b>"
        else:
            header = f"⚡  <b>{sc('LIVE TRANSFER')}</b>"

        lines = [
            header, "━━━━━━━━━━━━━━━━━━━━━━━━",
            f"⚡ {sc('Job')} #{job.job_id}",
            f"📊 {sc('Progress')}: <b>{done + failed}/{total}</b> ({pct}%)",
            f"<code>{bar}</code>", "",
            f"✅ {sc('Done')}: <b>{done}</b>   ⚠️ {sc('Failed')}: <b>{failed}</b>",
        ]

        if self.active:
            lines += ["", "━━━━━━━━━━━━━━━━━━━━━━━━",
                      f"⚡ {sc('ACTIVE')} ({len(self.active)})",
                      "━━━━━━━━━━━━━━━━━━━━━━━━"]
            for mid, info in list(self.active.items())[:3]:
                fn = info.get("filename", "?")
                if len(fn) > 28:
                    fn = fn[:25] + "..."
                size = info.get("size", 0)
                current = info.get("current", 0)
                phase = info.get("phase", "download")
                elapsed = max(0.01, time.time() - info.get("start", time.time()))
                if size:
                    fp = min(100, int(current / size * 100))
                else:
                    fp = 0
                speed = current / elapsed
                if speed > 1024 * 1024:
                    sp = f"{speed/1024/1024:.1f} MB/s"
                elif speed > 1024:
                    sp = f"{speed/1024:.0f} KB/s"
                else:
                    sp = f"{speed:.0f} B/s"
                emoji = "⬇️" if phase == "download" else "⬆️"
                label = sc("downloading") if phase == "download" else sc("uploading")
                lines.append(
                    f"{emoji} <b>#{mid}</b> — {html.escape(fn)}\n"
                    f"   {label} {fp}% ({current/1024/1024:.1f}/{size/1024/1024:.1f} MB)\n"
                    f"   ⚡ {sp}"
                )

        if self.recent_failures:
            lines += ["", "━━━━━━━━━━━━━━━━━━━━━━━━",
                      f"⚠️ {sc('RECENT FAILURES')}",
                      "━━━━━━━━━━━━━━━━━━━━━━━━"]
            for f in self.recent_failures:
                err = f.get("error", "?")[:60]
                lines.append(f"❌ #{f['msg_id']} — {html.escape(err)}")

        return "\n".join(lines)


# ============================================================
# TRANSFER ENGINE — UNCHANGED
# ============================================================
class JobState(Enum):
    RUNNING = "running"
    PAUSED = "paused"
    CANCELLED = "cancelled"


@dataclass
class Job:
    job_id: int
    user_id: int
    source_entity: object
    dest_entity: object
    source_id: str
    dest_id: str
    state: JobState = JobState.RUNNING
    done: int = 0
    failed: int = 0
    total_estimate: int = 0
    last_error: str = ""
    sem: asyncio.Semaphore = field(default_factory=lambda: asyncio.Semaphore(MAX_WORKERS))
    live: Optional[LiveDashboard] = None


class TransferEngine:
    def __init__(self):
        self.jobs = {}
        self.tasks = {}

    async def start(self, uid, source_entity, source_id, source_title,
                    dest_entity, dest_id, dest_title, bot=None, chat_id=None):
        client = await user_sessions.get(uid)
        if not client:
            raise RuntimeError("Connect your account with /login first.")
        try:
            total = (await client.get_messages(source_entity, limit=0)).total
        except Exception:
            total = 0
        job_id = await db.create_job(uid, source_id, source_title, dest_id, dest_title)
        job = Job(job_id=job_id, user_id=uid,
                  source_entity=source_entity, dest_entity=dest_entity,
                  source_id=source_id, dest_id=dest_id, total_estimate=total)
        if bot and chat_id:
            job.live = LiveDashboard(bot, chat_id, job)
            await job.live.start()
        self.jobs[job_id] = job
        self.tasks[job_id] = asyncio.create_task(self._run(job))
        return job_id

    def pause(self, job_id):
        j = self.jobs.get(job_id)
        if j and j.state == JobState.RUNNING:
            j.state = JobState.PAUSED
            return True
        return False

    def resume(self, job_id):
        j = self.jobs.get(job_id)
        if j and j.state == JobState.PAUSED:
            j.state = JobState.RUNNING
            return True
        return False

    def cancel(self, job_id):
        j = self.jobs.get(job_id)
        if j:
            j.state = JobState.CANCELLED
            t = self.tasks.get(job_id)
            if t and not t.done():
                t.cancel()
            return True
        return False

    async def _run(self, job):
        client = await user_sessions.get(job.user_id)
        if not client:
            await db.set_job_status(job.job_id, "failed")
            if job.live:
                await job.live.stop("failed")
            return
        try:
            pending_album = []
            pending_gid = None
            batch = []
            BATCH_SIZE = MAX_WORKERS * 2

            async for msg in client.iter_messages(job.source_entity, reverse=True):
                if job.state == JobState.CANCELLED:
                    await db.set_job_status(job.job_id, "cancelled")
                    if job.live:
                        await job.live.stop("cancelled")
                    return
                while job.state == JobState.PAUSED:
                    await asyncio.sleep(2)
                    if job.state == JobState.CANCELLED:
                        await db.set_job_status(job.job_id, "cancelled")
                        if job.live:
                            await job.live.stop("cancelled")
                        return
                if await db.is_done(job.job_id, msg.id):
                    continue
                if msg.grouped_id:
                    if pending_gid and msg.grouped_id != pending_gid:
                        await self._flush_album(job, client, pending_album)
                        pending_album = []
                    pending_gid = msg.grouped_id
                    pending_album.append(msg)
                    continue
                if pending_album:
                    await self._flush_album(job, client, pending_album)
                    pending_album, pending_gid = [], None
                batch.append(msg)
                if len(batch) >= BATCH_SIZE:
                    await self._process_batch(job, client, batch)
                    batch = []
            if batch:
                await self._process_batch(job, client, batch)
            if pending_album:
                await self._flush_album(job, client, pending_album)
            await db.set_job_status(job.job_id, "completed")
            log.info("Job %s completed: done=%s failed=%s", job.job_id, job.done, job.failed)
            if job.live:
                await job.live.stop("completed")
        except asyncio.CancelledError:
            await db.set_job_status(job.job_id, "cancelled")
            if job.live:
                await job.live.stop("cancelled")
            raise
        except Exception as e:
            log.exception("Job %s crashed", job.job_id)
            await db.set_job_status(job.job_id, "failed")
            job.last_error = str(e)[:200]
            if job.live:
                await job.live.stop("failed")

    async def _process_batch(self, job, client, messages):
        tasks = [self._process_one(job, client, msg) for msg in messages]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        for msg, result in zip(messages, results):
            if isinstance(result, Exception) and not isinstance(result, asyncio.CancelledError):
                log.warning("Batch item msg %s failed: %s", msg.id, result)

    async def _process_one(self, job, client, msg):
        async with job.sem:
            bio = None
            msg_id = msg.id
            try:
                if not msg.media:
                    text = msg.message or ""
                    if text:
                        while text:
                            await client.send_message(job.dest_entity, text[:4096], link_preview=False)
                            text = text[4096:]
                    await db.mark_done(job.job_id, msg_id)
                    job.done += 1
                    return

                if msg.poll or msg.geo or msg.contact or msg.dice or msg.game:
                    try:
                        if msg.poll:    await client.send_message(job.dest_entity, msg.poll)
                        elif msg.geo:   await client.send_message(job.dest_entity, msg.geo)
                        elif msg.contact: await client.send_message(job.dest_entity, msg.contact)
                        elif msg.dice:  await client.send_message(job.dest_entity, msg.dice)
                        elif msg.game:  await client.send_message(job.dest_entity, msg.game)
                        await db.mark_done(job.job_id, msg_id)
                        job.done += 1
                        return
                    except Exception as e:
                        log.warning("Special type msg %s failed: %s", msg_id, e)

                kind = _media_kind(msg)
                filename = _guess_filename(msg)
                size = _media_size(msg)
                if job.live:
                    job.live.add_active(msg_id, kind, filename, size)

                bio = await _download_to_memory(client, msg, job)

                if job.live:
                    job.live.update_active(msg_id, phase="upload", current=0)

                caption = (msg.message or "")[:1024] or None
                await _upload_from_memory(
                    client, job.dest_entity, bio, filename, caption, kind, msg, job, msg_id,
                )

                if job.live:
                    job.live.finish_active(msg_id, success=True)
                await db.mark_done(job.job_id, msg_id)
                job.done += 1

            except FloodWaitError as e:
                wait = e.seconds + 2
                log.warning("Flood-wait %ss on msg %s", wait, msg_id)
                await asyncio.sleep(wait)
                try:
                    bio = await _download_to_memory(client, msg, job)
                    filename = _guess_filename(msg)
                    caption = (msg.message or "")[:1024] or None
                    kind = _media_kind(msg)
                    await _upload_from_memory(
                        client, job.dest_entity, bio, filename, caption, kind, msg, job, msg_id,
                    )
                    if job.live:
                        job.live.finish_active(msg_id, success=True)
                    await db.mark_done(job.job_id, msg_id)
                    job.done += 1
                except Exception as e2:
                    if job.live:
                        job.live.finish_active(msg_id, success=False, error=str(e2))
                    await db.mark_failed(job.job_id, msg_id, str(e2))
                    job.failed += 1

            except asyncio.CancelledError:
                if job.live:
                    job.live.finish_active(msg_id, success=False, error="cancelled")
                raise
            except Exception as e:
                err = f"{type(e).__name__}: {e}"
                log.warning("msg %s failed: %s", msg_id, err)
                job.last_error = err[:200]
                if job.live:
                    job.live.finish_active(msg_id, success=False, error=err)
                await db.mark_failed(job.job_id, msg_id, err)
                job.failed += 1
                try:
                    await client.send_message(
                        job.dest_entity,
                        f"⚠️ Source message #{msg_id} could not be transferred.\n"
                        f"Reason: {err[:300]}",
                    )
                except Exception:
                    pass
            finally:
                if bio is not None:
                    try:
                        bio.close()
                    except Exception:
                        pass
                    gc.collect()

    async def _flush_album(self, job, client, album):
        todo = [m for m in album if not await db.is_done(job.job_id, m.id)]
        if not todo:
            return
        buffers = []
        try:
            for m in todo:
                if m.media and job.live:
                    job.live.add_active(m.id, _media_kind(m), _guess_filename(m), _media_size(m))

            async def download_one(m):
                if not m.media:
                    return None, m
                bio = await _download_to_memory(client, m, job)
                bio.name = _guess_filename(m)
                return bio, m

            results = await asyncio.gather(*[download_one(m) for m in todo], return_exceptions=True)
            files = []
            captions = []
            for i, (result, m) in enumerate(zip(results, todo)):
                if isinstance(result, Exception):
                    log.warning("Album item %s failed: %s", m.id, result)
                    if job.live:
                        job.live.finish_active(m.id, success=False, error=str(result))
                    await self._process_one(job, client, m)
                    continue
                bio, msg = result
                if bio is None:
                    await self._process_one(job, client, msg)
                    continue
                buffers.append(bio)
                files.append(bio)
                captions.append((m.message or "")[:1024] if i == 0 else "")
                if job.live:
                    job.live.update_active(m.id, phase="upload", current=0)

            if files:
                await client.send_file(job.dest_entity, files, caption=captions, force_document=False)

            for m in todo:
                if job.live:
                    job.live.finish_active(m.id, success=True)
                await db.mark_done(job.job_id, m.id)
                job.done += 1
        except Exception as e:
            err = f"album failed: {type(e).__name__}: {e}"
            log.warning(err)
            job.last_error = err[:200]
            for m in todo:
                if job.live:
                    job.live.finish_active(m.id, success=False, error=err)
                if await db.is_done(job.job_id, m.id):
                    continue
                await self._process_one(job, client, m)
        finally:
            for b in buffers:
                try:
                    b.close()
                except Exception:
                    pass
            buffers.clear()
            gc.collect()


engine = TransferEngine()


# ============================================================
# PREMIUM UI HELPERS — UNCHANGED
# ============================================================
def _header(title):
    return f"┌──────────────────────────┐\n│  {sc(title)}  │\n└──────────────────────────┘"

def _divider():
    return "━━━━━━━━━━━━━━━━━━━━━━━━━━"

def _progress_bar(pct, width=18):
    filled = max(0, min(width, int(width * pct / 100)))
    return "▰" * filled + "▱" * (width - filled)


def _build_confirm_card(src, dst):
    text = (
        _header("Confirm Transfer") + "\n\n"
        f"📥 {sc('Source')}\n<b>{html.escape(src['title'])}</b>\n"
        f"<code>{html.escape(src['id'])}</code>\n\n"
        f"📤 {sc('Destination')}\n<b>{html.escape(dst['title'])}</b>\n"
        f"<code>{html.escape(dst['id'])}</code>\n\n"
        f"{_divider()}\n⚡ {sc('Method')}\n{_divider()}\n"
        f"• {sc('Download to RAM (parallel)')}\n"
        f"• {sc('Re-upload as new message')}\n"
        f"• {sc('Workers')}: {MAX_WORKERS}  ×  {sc('DL Conn')}: {DL_CONNECTIONS}\n"
        f"• {sc('No forwarding — bypasses copy locks')}\n"
        f"• {sc('Live progress dashboard')}\n\n"
        f"✨ {sc('Ready to launch.')}"
    )
    kb = [
        [InlineKeyboardButton("✅  ʟᴀᴜɴᴄʜ ᴛʀᴀɴsꜰᴇʀ", callback_data="start_transfer")],
        [InlineKeyboardButton("❌  ᴄᴀɴᴄᴇʟ", callback_data="cancel_setup")],
    ]
    return text, InlineKeyboardMarkup(kb)


def _build_status_text(j, done, failed):
    job = engine.jobs.get(j["id"])
    total = job.total_estimate if job else 0
    pct = min(100, int(done / total * 100)) if total else 0
    bar = _progress_bar(pct)
    emoji = {"running": "🔄", "paused": "⏸️", "completed": "✅",
             "cancelled": "🛑", "failed": "❌"}.get(j["status"], "ℹ️")
    last = (job.last_error if job else "") or "—"
    return (
        _header("Transfer Status") + "\n\n"
        f"{emoji} {sc('Job')} #{j['id']} — {sc(j['status'])}\n\n"
        f"<code>{bar}</code>  <b>{pct}%</b>\n\n{_divider()}\n\n"
        f"✅ {sc('Completed')}   <b>{done}</b>\n"
        f"⚠️ {sc('Failed')}      <b>{failed}</b>\n"
        f"🔄 {sc('Remaining')}   <b>{max(0, total - done - failed)}</b>\n"
        f"📦 {sc('Total')}       <b>{total}</b>\n\n"
        f"{_divider()}\n<i>{sc('Last error')}: {html.escape(str(last))}</i>"
    )


# ============================================================
# AUTH + COMMANDS
# ============================================================
def auth_required(func):
    async def wrapper(update, context):
        uid = update.effective_user.id
        if ALLOWED_USER_IDS and uid not in ALLOWED_USER_IDS:
            await update.effective_message.reply_text(sc("⛔ ɴᴏᴛ ᴀᴜᴛʜᴏʀɪᴢᴇᴅ"))
            return
        return await func(update, context)
    return wrapper


async def cmd_start(update, context):
    uid = update.effective_user.id
    connected = sc("✅ connected") if await user_sessions.get(uid) else sc("❌ not connected")
    text = (
        _header("Channel Transfer Bot") + "\n"
        f"      {sc('Premium Edition')} ✨\n\n"
        f"{sc('Status')}: {connected}\n\n"
        f"{_divider()}\n📋 {sc('Commands')}\n{_divider()}\n\n"
        f"/login   — {sc('connect account')}\n"
        f"/logout  — {sc('disconnect')}\n"
        f"/source  — {sc('pick source channel')}\n"
        f"/transfer — {sc('pick destination')}\n"
        f"/status  — {sc('show progress')}\n"
        f"/pause   — {sc('pause transfer')}\n"
        f"/resume  — {sc('resume transfer')}\n"
        f"/cancel  — {sc('cancel transfer')}\n"
        f"/help    — {sc('instructions')}\n\n"
        f"{_divider()}\n"
        f"⚡ {sc('Parallel downloads')}: {DL_CONNECTIONS} {sc('connections')}\n"
        f"📦 {sc('Files up to 2 GB (4 GB Premium).')}"
    )
    kb = [
        [InlineKeyboardButton("📥  sᴏᴜʀᴄᴇ", callback_data="dash_source"),
         InlineKeyboardButton("📤  ᴛʀᴀɴsꜰᴇʀ", callback_data="dash_transfer")],
        [InlineKeyboardButton("📊  sᴛᴀᴛᴜs", callback_data="dash_status"),
         InlineKeyboardButton("❓  ʜᴇʟᴘ", callback_data="dash_help")],
    ]
    await update.effective_message.reply_text(
        text, reply_markup=InlineKeyboardMarkup(kb), parse_mode="HTML",
    )


async def cmd_help(update, context):
    text = (
        _header("Instructions") + "\n\n"
        f"1️⃣ /login — {sc('phone + OTP')}\n"
        f"2️⃣ /source — {sc('send source channel reference')}\n"
        f"3️⃣ /transfer — {sc('send destination channel reference')}\n"
        f"4️⃣ {sc('confirm and launch')}\n"
        f"5️⃣ {sc('watch the live dashboard')}\n\n"
        f"{_divider()}\n📥 {sc('Accepted formats')}\n{_divider()}\n\n"
        f"• <code>@username</code>\n"
        f"• <code>-1001234567890</code>\n"
        f"• <code>t.me/username</code>\n\n"
        f"{_divider()}\n⚡ {sc('How It Works')}\n{_divider()}\n\n"
        f"• {sc('Splits each file into')} {DL_CONNECTIONS} {sc('parallel ranges')}\n"
        f"• {sc('Downloads all ranges simultaneously')}\n"
        f"• {sc('Re-uploads via your account')}\n"
        f"• {sc('No forwarding — bypasses copy locks')}\n"
        f"• {sc('Live progress dashboard')}\n\n"
        f"{_divider()}\n📦 {sc('Limits')}\n{_divider()}\n\n"
        f"• {sc('2 GB per file (4 GB Premium)')}\n"
        f"• {sc('Telegram rate limits apply')}\n"
        f"• {sc('Parallel workers')}: {MAX_WORKERS}\n"
        f"• {sc('Download connections per file')}: {DL_CONNECTIONS}"
    )
    await update.effective_message.reply_text(text, parse_mode="HTML")


@auth_required
async def cmd_login(update, context):
    uid = update.effective_user.id
    if await user_sessions.get(uid):
        await update.effective_message.reply_text(
            _header("Already Connected") + "\n\n" + sc("Use /logout to disconnect."),
            parse_mode="HTML",
        )
        return
    await user_sessions.new_login_client(uid)
    pending_login[uid] = {"phone": None, "need_2fa": False}
    await update.effective_message.reply_text(
        _header("Login") + "\n\n" +
        sc("Send your phone number in international format:") +
        "\n<i>e.g. +1234567890</i>",
        parse_mode="HTML",
    )


async def _login_phone(update, ctx):
    uid = update.effective_user.id
    phone = update.message.text.strip().replace(" ", "")
    if not re.fullmatch(r"\+?\d{7,15}", phone):
        await update.message.reply_text(sc("❌ ɪɴᴠᴀʟɪᴅ ᴘʜᴏɴᴇ. ᴛʀʏ ᴀɢᴀɪɴ:"))
        return
    client = user_sessions.clients.get(uid)
    try:
        sent = await client.send_code_request(phone)
        pending_login[uid] = {"phone": phone, "hash": sent.phone_code_hash, "need_2fa": False}
        await update.message.reply_text(
            _header("OTP Sent") + "\n\n" + sc("Enter the code you received:"),
            parse_mode="HTML",
        )
    except Exception as e:
        await update.message.reply_text(f"❌ {e}")
        await user_sessions.drop(uid)
        pending_login.pop(uid, None)


async def _login_otp(update, ctx):
    uid = update.effective_user.id
    st = pending_login.get(uid)
    if not st:
        return
    client = user_sessions.clients.get(uid)
    try:
        await client.sign_in(phone=st["phone"], code=update.message.text.strip(),
                             phone_code_hash=st["hash"])
        await user_sessions.save(uid, st["phone"])
        pending_login.pop(uid, None)
        await update.message.reply_text(
            _header("Login Successful") + "\n\n" + sc("Session stored securely."),
            parse_mode="HTML",
        )
    except SessionPasswordNeededError:
        st["need_2fa"] = True
        await update.message.reply_text(
            _header("2FA Required") + "\n\n" + sc("Enter your password:"),
            parse_mode="HTML",
        )
    except (PhoneCodeInvalidError, PhoneCodeExpiredError):
        await update.message.reply_text(sc("❌ ɪɴᴠᴀʟɪᴅ/ᴇxᴘɪʀᴇᴅ ᴄᴏᴅᴇ. ᴜsᴇ /login ᴀɢᴀɪɴ."))
        await user_sessions.drop(uid)
        pending_login.pop(uid, None)
    except Exception as e:
        await update.message.reply_text(f"❌ {e}")
        await user_sessions.drop(uid)
        pending_login.pop(uid, None)


async def _login_2fa(update, ctx):
    uid = update.effective_user.id
    st = pending_login.get(uid)
    if not st:
        return
    client = user_sessions.clients.get(uid)
    try:
        await client.sign_in(password=update.message.text)
        await user_sessions.save(uid, st.get("phone", ""))
        pending_login.pop(uid, None)
        await update.message.reply_text(
            _header("Login Successful") + "\n\n" + sc("2FA verified. Session stored."),
            parse_mode="HTML",
        )
    except Exception as e:
        await update.message.reply_text(f"❌ {e}")
        await user_sessions.drop(uid)
        pending_login.pop(uid, None)


@auth_required
async def cmd_logout(update, context):
    uid = update.effective_user.id
    await user_sessions.drop(uid)
    await db.logout(uid)
    pending_login.pop(uid, None)
    context.user_data.pop("selected_source", None)
    context.user_data.pop("dest_channel", None)
    await update.effective_message.reply_text(
        _header("Logged Out") + "\n\n" + sc("Session cleared."),
        parse_mode="HTML",
    )


@auth_required
async def cmd_source(update, context):
    uid = update.effective_user.id
    if not await user_sessions.get(uid):
        await update.effective_message.reply_text(
            _header("Login Required") + "\n\n" + sc("Use /login first."),
            parse_mode="HTML",
        )
        return
    context.user_data["awaiting_source"] = True
    await update.effective_message.reply_text(
        _header("Source Channel") + "\n\n" +
        sc("Send the source channel reference:") +
        "\n\n• <code>@username</code>\n• <code>-1001234567890</code>\n"
        "• <code>t.me/username</code>\n\n" +
        f"⚠️ {sc('Your account must be a member.')}",
        parse_mode="HTML",
    )


async def _handle_source(update, context):
    context.user_data.pop("awaiting_source", None)
    uid = update.effective_user.id
    client = await user_sessions.get(uid)
    if not client:
        await update.message.reply_text(sc("❌ ᴜsᴇ /login ꜰɪʀsᴛ."))
        return
    text = (update.message.text or "").strip()
    if not text:
        await update.message.reply_text(sc("❌ ᴇᴍᴘᴛʏ ɪɴᴘᴜᴛ. ᴜsᴇ /source ᴀɢᴀɪɴ."))
        return
    try:
        entity = await _resolve_entity(client, text)
    except Exception as e:
        await update.message.reply_text(f"❌ {html.escape(str(e))}")
        return
    try:
        await client.get_messages(entity, limit=1)
    except Exception as e:
        await update.message.reply_text(f"❌ {sc('Cannot access channel')}: {html.escape(str(e))}")
        return
    title = _title(entity)
    context.user_data["selected_source"] = {
        "entity": entity, "id": _db_id(entity),
        "title": title, "username": getattr(entity, "username", None),
    }
    context.user_data.pop("dest_channel", None)
    kb = [[InlineKeyboardButton("📤  sᴇʟᴇᴄᴛ ᴅᴇsᴛɪɴᴀᴛɪᴏɴ  →", callback_data="pick_dst_trigger")]]
    await update.message.reply_text(
        _header("Source Set") + "\n\n"
        f"📥 <b>{html.escape(title)}</b>\n"
        f"<code>{html.escape(_db_id(entity))}</code>\n\n"
        f"{sc('Next step')}: {sc('pick the destination channel.')}",
        reply_markup=InlineKeyboardMarkup(kb), parse_mode="HTML",
    )


@auth_required
async def cmd_transfer(update, context):
    uid = update.effective_user.id
    if not await user_sessions.get(uid):
        await update.effective_message.reply_text(
            _header("Login Required") + "\n\n" + sc("Use /login first."), parse_mode="HTML",
        )
        return
    if not context.user_data.get("selected_source"):
        await update.effective_message.reply_text(
            _header("Source Required") + "\n\n" +
            sc("Use /source first to pick the source channel."), parse_mode="HTML",
        )
        return
    context.user_data["awaiting_dest"] = True
    src = context.user_data["selected_source"]
    await update.effective_message.reply_text(
        _header("Destination Channel") + "\n\n" +
        f"📥 {sc('Source')}: <b>{html.escape(src['title'])}</b>\n"
        f"<code>{html.escape(src['id'])}</code>\n\n" +
        sc("Send the destination channel reference:") +
        "\n\n• <code>@username</code>\n• <code>-1001234567890</code>\n"
        "• <code>t.me/username</code>\n\n" +
        f"⚠️ {sc('Your account must be admin with posting rights.')}",
        parse_mode="HTML",
    )


async def _handle_dest(update, context):
    context.user_data.pop("awaiting_dest", None)
    uid = update.effective_user.id
    client = await user_sessions.get(uid)
    src = context.user_data.get("selected_source")
    if not src or not client:
        await update.message.reply_text(sc("❌ ᴜsᴇ /source ᴀɴᴅ /login ꜰɪʀsᴛ."))
        return
    text = (update.message.text or "").strip()
    if not text:
        await update.message.reply_text(sc("❌ ᴇᴍᴘᴛʏ ɪɴᴘᴜᴛ. ᴜsᴇ /transfer ᴀɢᴀɪɴ."))
        return
    try:
        entity = await _resolve_entity(client, text)
    except Exception as e:
        await update.message.reply_text(f"❌ {html.escape(str(e))}")
        return
    try:
        await client.get_messages(entity, limit=1)
    except Exception as e:
        await update.message.reply_text(f"❌ {sc('Cannot access destination')}: {html.escape(str(e))}")
        return
    title = _title(entity)
    dst = {"entity": entity, "id": _db_id(entity),
           "title": title, "username": getattr(entity, "username", None)}
    context.user_data["dest_channel"] = dst
    text, kb = _build_confirm_card(src, dst)
    await update.message.reply_text(text, reply_markup=kb, parse_mode="HTML")


@auth_required
async def cmd_pause(update, context):
    j = await db.active_job(update.effective_user.id)
    if not j:
        await update.effective_message.reply_text(sc("ℹ️ ɴᴏ ᴀᴄᴛɪᴠᴇ ᴊᴏʙ."))
        return
    ok = engine.pause(j["id"])
    if ok:
        await db.set_job_status(j["id"], "paused")
        await update.effective_message.reply_text(
            _header("Paused") + "\n\n" + sc("Job") + f" #{j['id']}\n" +
            sc("Use /resume to continue."), parse_mode="HTML",
        )
    else:
        await update.effective_message.reply_text(sc("⚠️ ᴄᴀɴɴᴏᴛ ᴘᴀᴜsᴇ."))


@auth_required
async def cmd_resume(update, context):
    j = await db.active_job(update.effective_user.id)
    if not j:
        await update.effective_message.reply_text(sc("ℹ️ ɴᴏ ᴀᴄᴛɪᴠᴇ ᴊᴏʙ."))
        return
    ok = engine.resume(j["id"])
    if ok:
        await db.set_job_status(j["id"], "running")
        await update.effective_message.reply_text(
            _header("Resumed") + "\n\n" + sc("Job") + f" #{j['id']}\n" +
            sc("Transfer is running."), parse_mode="HTML",
        )
    else:
        await update.effective_message.reply_text(sc("⚠️ ᴄᴀɴɴᴏᴛ ʀᴇsᴜᴍᴇ."))


@auth_required
async def cmd_cancel(update, context):
    j = await db.active_job(update.effective_user.id)
    if not j:
        await update.effective_message.reply_text(sc("ℹ️ ɴᴏ ᴀᴄᴛɪᴠᴇ ᴊᴏʙ."))
        return
    ok = engine.cancel(j["id"])
    if ok:
        await update.effective_message.reply_text(
            _header("Cancelled") + "\n\n" + sc("Job") + f" #{j['id']}", parse_mode="HTML",
        )
    else:
        await update.effective_message.reply_text(sc("⚠️ ᴄᴀɴɴᴏᴛ ᴄᴀɴᴄᴇʟ."))


@auth_required
async def cmd_status(update, context):
    j = await db.active_job(update.effective_user.id)
    if not j:
        await update.effective_message.reply_text(
            _header("Status") + "\n\n" + sc("No active job."), parse_mode="HTML",
        )
        return
    done, failed = await db.counters(j["id"])
    await update.effective_message.reply_text(
        _build_status_text(j, done, failed), parse_mode="HTML",
    )


async def on_callback(update, context):
    q = update.callback_query
    await q.answer()
    data = q.data

    if data == "dash_source":
        await cmd_source(update, context); return
    if data == "dash_transfer":
        await cmd_transfer(update, context); return
    if data == "dash_status":
        await cmd_status(update, context); return
    if data == "dash_help":
        await cmd_help(update, context); return
    if data == "pick_dst_trigger":
        await cmd_transfer(update, context); return

    if data == "cancel_setup":
        context.user_data.pop("awaiting_source", None)
        context.user_data.pop("awaiting_dest", None)
        await q.edit_message_text(sc("🚫 ᴄᴀɴᴄᴇʟʟᴇᴅ."))
        return

    if data == "start_transfer":
        uid = update.effective_user.id
        src = context.user_data.get("selected_source")
        dst = context.user_data.get("dest_channel")
        if not src or not dst:
            await q.edit_message_text(
                sc("❌ ᴍɪssɪɴɢ sᴏᴜʀᴄᴇ/ᴅᴇsᴛɪɴᴀᴛɪᴏɴ. ᴜsᴇ /source ᴀɴᴅ /transfer ᴀɢᴀɪɴ.")
            )
            return
        await q.edit_message_text(
            _header("Launching") + "\n\n" + sc("Starting transfer…"), parse_mode="HTML",
        )
        try:
            job_id = await engine.start(
                uid,
                source_entity=src["entity"], source_id=src["id"], source_title=src["title"],
                dest_entity=dst["entity"], dest_id=dst["id"], dest_title=dst["title"],
                bot=context.bot, chat_id=update.effective_chat.id,
            )
            await q.message.reply_text(
                _header("Transfer Started") + "\n\n"
                f"⚡ {sc('Job')}: <code>{job_id}</code>\n"
                f"📥 {sc('Source')}: <b>{html.escape(src['title'])}</b>\n"
                f"📤 {sc('Destination')}: <b>{html.escape(dst['title'])}</b>\n\n"
                f"{sc('A live dashboard above will update every 2 seconds.')}\n"
                f"⚡ {sc('Parallel downloads')}: {DL_CONNECTIONS} {sc('connections')}\n\n"
                f"{sc('Commands')}:\n/status — {sc('progress')}\n"
                f"/pause  — {sc('temporary halt')}\n/cancel — {sc('stop job')}",
                parse_mode="HTML",
            )
        except Exception as e:
            log.exception("start failed")
            await q.message.reply_text(f"❌ {html.escape(str(e))}")
        return


async def on_text(update, context):
    uid = update.effective_user.id
    st = pending_login.get(uid)
    if st:
        if st.get("need_2fa"):
            await _login_2fa(update, context); return
        if not st.get("phone"):
            await _login_phone(update, context); return
        await _login_otp(update, context); return
    if context.user_data.get("awaiting_source"):
        await _handle_source(update, context); return
    if context.user_data.get("awaiting_dest"):
        await _handle_dest(update, context); return


def main():
    if not API_ID or not API_HASH or not BOT_TOKEN:
        raise SystemExit(
            "Missing TELEGRAM_API_ID / TELEGRAM_API_HASH / TELEGRAM_BOT_TOKEN. "
            "Make sure .env exists in the same folder."
        )
    app = Application.builder().token(BOT_TOKEN).build()
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("help", cmd_help))
    app.add_handler(CommandHandler("login", cmd_login))
    app.add_handler(CommandHandler("logout", cmd_logout))
    app.add_handler(CommandHandler("source", cmd_source))
    app.add_handler(CommandHandler("transfer", cmd_transfer))
    app.add_handler(CommandHandler("pause", cmd_pause))
    app.add_handler(CommandHandler("resume", cmd_resume))
    app.add_handler(CommandHandler("cancel", cmd_cancel))
    app.add_handler(CommandHandler("status", cmd_status))
    app.add_handler(CallbackQueryHandler(on_callback))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text))
    log.info("Bot starting…")
    app.run_polling(allowed_updates=Update.ALL_TYPES)


if __name__ == "__main__":
    main()