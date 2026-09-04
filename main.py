#!/usr/bin/env python3
# ===================================================================
#  Instagram Compressing Worker Bot (ULTIMATE ADVANCED EDITION)
#  - 100% Foolproof Task Receiver (Bypasses Pyrogram Channel Filter Bugs)
#  - Zero Race Conditions (Hands off DB state after upload)
#  - Isolated SQLite Session (No locking conflicts with Main Bot)
#  - Admin Dashboard with Active & Pending Task Cancellation
#  - Hardware Accel, Adaptive CRF & True Async FFmpeg
# ===================================================================

import os
import sys
import re
import json
import time
import shutil
import asyncio
import logging
import subprocess
import threading
import uuid
from datetime import datetime, timedelta, timezone
from http.server import HTTPServer, BaseHTTPRequestHandler
from typing import Optional, Dict, Any, List, Tuple

from dotenv import load_dotenv
load_dotenv()

from pymongo import MongoClient, ReturnDocument
from pymongo.errors import PyMongoError

from pyrogram import Client, filters, enums, idle
from pyrogram.errors import FloodWait, MessageNotModified, RPCError
from pyrogram.types import (
    InputMediaVideo,
    InputMediaPhoto,
    InlineKeyboardMarkup,
    InlineKeyboardButton,
    CallbackQuery,
    Message,
)

import psutil

# ===================================================================
# ============================ LOGGING ==============================
# ===================================================================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("worker_bot.log"),
    ],
)
logger = logging.getLogger("BotWorker")

# ===================================================================
# ================ BOOTSTRAP ENV VARIABLES ==========================
# ===================================================================
API_ID_STR = os.getenv("TELEGRAM_API_ID")
API_HASH = os.getenv("TELEGRAM_API_HASH")
BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN")
MONGO_URI = os.getenv("MONGO_DB")

SEED_ADMIN_ID = os.getenv("ADMIN_ID")
SEED_WORKER_CHANNEL_ID = os.getenv("WORKER_CHANNEL_ID")
SEED_LOG_CHANNEL_ID = os.getenv("LOG_CHANNEL_ID")

if not all([API_ID_STR, API_HASH, BOT_TOKEN, MONGO_URI]):
    logger.critical("FATAL ERROR (WORKER): Missing essential bootstrap variables.")
    sys.exit(1)

API_ID = int(API_ID_STR)
WORKER_INSTANCE_ID = uuid.uuid4().hex[:8]
logger.info(f"Running in DEDICATED WORKER mode. Instance ID: {WORKER_INSTANCE_ID}")

# ===================================================================
# ========================= DATABASE LAYER ===========================
# ===================================================================
DB_NAME = "InstaData"
TASKS_COLLECTION = "tasks"
SETTINGS_COLLECTION = "settings"
SETTINGS_DOC_ID = "worker_config"

STATUS_PENDING = "pending_conversion"
STATUS_CONVERTING = "converting"
STATUS_CONVERTED = "converted"
STATUS_FAILED = "failed"

mongo: Optional[MongoClient] = None
db = None

def db_get_task(task_id: str) -> Optional[dict]:
    return db[TASKS_COLLECTION].find_one({"_id": task_id})

def db_claim_task(task_id: str) -> Optional[dict]:
    return db[TASKS_COLLECTION].find_one_and_update(
        {"_id": task_id, "status": STATUS_PENDING},
        {
            "$set": {
                "status": STATUS_CONVERTING,
                "worker_id": WORKER_INSTANCE_ID,
                "started_at": datetime.now(timezone.utc),
            }
        },
        return_document=ReturnDocument.BEFORE,
    )

def db_update_task(task_id: str, **fields):
    fields["updated_at"] = datetime.now(timezone.utc)
    db[TASKS_COLLECTION].update_one({"_id": task_id}, {"$set": fields})

def db_find_stuck_tasks(older_than_minutes: int = 10) -> List[dict]:
    cutoff = datetime.now(timezone.utc) - timedelta(minutes=older_than_minutes)
    return list(
        db[TASKS_COLLECTION].find(
            {"status": STATUS_CONVERTING, "started_at": {"$lt": cutoff}}
        )
    )

def db_task_stats() -> Dict[str, int]:
    stats = {}
    for status in (STATUS_PENDING, STATUS_CONVERTING, STATUS_CONVERTED, STATUS_FAILED):
        stats[status] = db[TASKS_COLLECTION].count_documents({"status": status})
    return stats

# ===================================================================
# ===================== DYNAMIC CONFIG (MongoDB) =====================
# ===================================================================
DEFAULT_CONFIG = {
    "_id": SETTINGS_DOC_ID,
    "admin_ids": [],
    "worker_channel_id": None,
    "log_channel_id": None,
    "max_retries": 3,
    "cleanup_immediately": True,
    "ffmpeg": {
        "hwaccel_enabled": True,
        "preset": "medium",
        "base_crf": 20,
        "adaptive_crf": True,
        "audio_bitrate": "192k",
        "audio_sample_rate": "48000",
    },
    "watermark": {
        "enabled": False,
        "type": "text",
        "text": "",
        "image_path": "",
        "position": "bottom_right",
        "opacity": 0.5,
        "scale": 0.15,
        "margin": 20,
    },
}

class ConfigManager:
    def __init__(self):
        self._data: Dict[str, Any] = {}
        self._lock = asyncio.Lock()

    async def load(self):
        doc = await asyncio.to_thread(db[SETTINGS_COLLECTION].find_one, {"_id": SETTINGS_DOC_ID})
        if doc is None:
            doc = json.loads(json.dumps(DEFAULT_CONFIG))
            if SEED_ADMIN_ID:
                doc["admin_ids"] = [int(x) for x in re.split(r"[,\s]+", SEED_ADMIN_ID) if x]
            if SEED_WORKER_CHANNEL_ID:
                doc["worker_channel_id"] = int(SEED_WORKER_CHANNEL_ID)
            if SEED_LOG_CHANNEL_ID:
                doc["log_channel_id"] = int(SEED_LOG_CHANNEL_ID)
            await asyncio.to_thread(db[SETTINGS_COLLECTION].insert_one, doc)
        else:
            doc = self._deep_merge_defaults(doc, DEFAULT_CONFIG)
        self._data = doc

    @staticmethod
    def _deep_merge_defaults(existing: dict, defaults: dict) -> dict:
        for key, value in defaults.items():
            if key not in existing:
                existing[key] = value
            elif isinstance(value, dict) and isinstance(existing.get(key), dict):
                existing[key] = ConfigManager._deep_merge_defaults(existing[key], value)
        return existing

    def get(self, dotted_key: str, default=None):
        node = self._data
        for part in dotted_key.split("."):
            if isinstance(node, dict) and part in node:
                node = node[part]
            else:
                return default
        return node

    async def set(self, dotted_key: str, value: Any):
        async with self._lock:
            parts = dotted_key.split(".")
            node = self._data
            for part in parts[:-1]:
                node = node.setdefault(part, {})
            node[parts[-1]] = value
            await asyncio.to_thread(
                db[SETTINGS_COLLECTION].update_one,
                {"_id": SETTINGS_DOC_ID},
                {"$set": {dotted_key: value}},
            )

    @property
    def admin_ids(self) -> List[int]:
        return self.get("admin_ids", []) or []

    @property
    def worker_channel_id(self) -> Optional[int]:
        v = self.get("worker_channel_id")
        return int(v) if v is not None else None

    @property
    def log_channel_id(self) -> Optional[int]:
        v = self.get("log_channel_id")
        return int(v) if v is not None else None

    def as_pretty_json(self) -> str:
        safe = json.loads(json.dumps(self._data, default=str))
        return json.dumps(safe, indent=2, ensure_ascii=False)

config = ConfigManager()

def is_admin(user_id: int) -> bool:
    return user_id in config.admin_ids

admin_only = filters.create(lambda _, __, m: bool(m.from_user) and is_admin(m.from_user.id))

# ===================================================================
# ====================== FFPROBE / MEDIA ANALYSIS ====================
# ===================================================================
_TENBIT_PIXFMT_HINTS = ("10le", "10be", "12le", "12be", "p010", "yuv420p10")

def probe_media(path: str) -> Optional[dict]:
    try:
        command = [
            "ffprobe", "-v", "quiet", "-print_format", "json",
            "-show_format", "-show_streams", path,
        ]
        result = subprocess.run(command, check=True, capture_output=True, text=True, encoding="utf-8")
        data = json.loads(result.stdout)
    except Exception as e:
        logger.error(f"ffprobe failed for '{path}': {e}")
        return None

    info = {
        "duration": float(data.get("format", {}).get("duration", 0) or 0),
        "size_bytes": int(data.get("format", {}).get("size", 0) or 0),
        "video": None,
        "audio": None,
    }
    for stream in data.get("streams", []):
        if stream.get("codec_type") == "video" and info["video"] is None:
            info["video"] = {
                "codec_name": stream.get("codec_name"),
                "pix_fmt": stream.get("pix_fmt", "") or "",
                "bits_per_raw_sample": stream.get("bits_per_raw_sample"),
                "width": stream.get("width"),
                "height": stream.get("height"),
                "bit_rate": int(stream.get("bit_rate", 0) or 0),
            }
        elif stream.get("codec_type") == "audio" and info["audio"] is None:
            info["audio"] = {
                "codec_name": stream.get("codec_name"),
                "sample_rate": stream.get("sample_rate"),
                "bit_rate": int(stream.get("bit_rate", 0) or 0),
            }
    return info

def is_10bit(video_stream: dict) -> bool:
    if not video_stream: return False
    pix_fmt = (video_stream.get("pix_fmt") or "").lower()
    if any(hint in pix_fmt for hint in _TENBIT_PIXFMT_HINTS): return True
    bprs = video_stream.get("bits_per_raw_sample")
    try: return bprs is not None and int(bprs) > 8
    except (TypeError, ValueError): return False

def video_stream_is_compatible(video_stream: dict) -> bool:
    if not video_stream: return True
    if is_10bit(video_stream): return False
    if (video_stream.get("codec_name") or "").lower() != "h264": return False
    if (video_stream.get("pix_fmt") or "").lower() != "yuv420p": return False
    return True

def audio_stream_is_compatible(audio_stream: dict) -> bool:
    if not audio_stream: return True
    return (audio_stream.get("codec_name") or "").lower() == "aac"

_HWACCEL_ENCODER_CHAIN = [
    ("h264_nvenc", "NVIDIA NVENC"),
    ("h264_qsv", "Intel QuickSync"),
    ("h264_vaapi", "VAAPI"),
]
_available_hw_encoders: List[Tuple[str, str]] = []

def detect_hwaccel_encoders():
    global _available_hw_encoders
    try:
        result = subprocess.run(["ffmpeg", "-hide_banner", "-encoders"], check=True, capture_output=True, text=True)
        _available_hw_encoders = [(n, l) for n, l in _HWACCEL_ENCODER_CHAIN if n in result.stdout]
    except Exception:
        _available_hw_encoders = []

def encoder_chain_for_attempt(attempt: int, hwaccel_enabled: bool) -> List[str]:
    if attempt == 1 and hwaccel_enabled and _available_hw_encoders:
        return [_available_hw_encoders[0][0], "libx264"]
    return ["libx264"]

def compute_adaptive_crf(video_stream: dict, duration: float, size_bytes: int, base_crf: int) -> int:
    if not video_stream or not duration: return base_crf
    pixels = (video_stream.get("width") or 1280) * (video_stream.get("height") or 720)
    source_kbps = video_stream.get("bit_rate", 0) / 1000
    if source_kbps <= 0 and size_bytes and duration:
        source_kbps = (size_bytes * 8 / 1000) / duration
    bpp = (source_kbps * 1000) / pixels if pixels else 0
    if bpp >= 0.12: crf = base_crf - 3
    elif bpp >= 0.06: crf = base_crf
    else: crf = base_crf + 3
    return max(16, min(28, crf))

def build_watermark_filter(wm_config: dict) -> Optional[str]:
    if not wm_config.get("enabled"): return None
    margin = int(wm_config.get("margin", 20))
    pos_map = {
        "top_left": ("{margin}", "{margin}"),
        "top_right": ("W-w-{margin}", "{margin}"),
        "bottom_left": ("{margin}", "H-h-{margin}"),
        "bottom_right": ("W-w-{margin}", "H-h-{margin}"),
        "center": ("(W-w)/2", "(H-h)/2"),
    }
    x_expr, y_expr = pos_map.get(wm_config.get("position", "bottom_right"), pos_map["bottom_right"])
    x_expr, y_expr = x_expr.format(margin=margin), y_expr.format(margin=margin)
    opacity = max(0.0, min(1.0, float(wm_config.get("opacity", 0.5))))

    if wm_config.get("type") == "image" and os.path.exists(wm_config.get("image_path", "")):
        scale = float(wm_config.get("scale", 0.15))
        return (
            f"movie={wm_config['image_path']}[wm];"
            f"[wm]format=rgba,colorchannelmixer=aa={opacity}[wm2];"
            f"[in][wm2]scale2ref=w=main_w*{scale}:h=ow/mdar[base][wm3];"
            f"[base][wm3]overlay=x={x_expr}:y={y_expr}[out]"
        )

    text = (wm_config.get("text") or "").strip().replace(":", "\\:").replace("'", "\\'")
    if not text: return None
    return (
        f"drawtext=text='{text}':fontcolor=white@{opacity}:fontsize=h*0.045:"
        f"box=1:boxcolor=black@{max(0.0, opacity - 0.2)}:boxborderw=8:"
        f"x={x_expr.replace('w-w', 'text_w').replace('W-w', 'w-text_w-0')}:"
        f"y={y_expr.replace('h-h', 'text_h').replace('H-h', 'h-text_h-0')}"
    )

def diagnose_ffmpeg_error(stderr_text: str) -> str:
    patterns = [
        (r"no space left on device", "Server ran out of disk space."),
        (r"unknown encoder", "Encoder unavailable on this server."),
        (r"invalid data", "Source file corrupted or unsupported."),
        (r"moov atom not found", "Source video incomplete."),
        (r"too big|too large", "Resolution exceeds limits."),
        (r"could not open encoder", "Failed to initialize video encoder."),
        (r"permission denied", "Permission denied processing file."),
    ]
    lowered = (stderr_text or "").lower()
    for p, h in patterns:
        if re.search(p, lowered): return h
    return f"FFmpeg error: {(stderr_text or '').strip().splitlines()[-1:][0][:150] if stderr_text else 'Unknown'}"

# ===================================================================
# =============== CORE CONVERSION: TRUE ASYNC ENGINE =================
# ===================================================================
async def _run_ffmpeg(command: List[str], timeout: int = 600) -> Tuple[bool, str]:
    """True Async FFmpeg runner allowing seamless cancellation"""
    try:
        process = await asyncio.create_subprocess_exec(
            *command,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE
        )
        try:
            stdout, stderr = await asyncio.wait_for(process.communicate(), timeout=timeout)
            if process.returncode == 0:
                return True, stderr.decode()
            return False, stderr.decode()
        except asyncio.TimeoutError:
            process.kill()
            return False, "FFmpeg process timed out"
        except asyncio.CancelledError:
            process.kill()
            raise
    except Exception as e:
        return False, str(e)

def _build_ffmpeg_command(
    input_file: str, output_file: str, video_ok: bool, audio_ok: bool,
    video_encoder: str, crf: int, preset: str, audio_bitrate: str,
    audio_sample_rate: str, watermark_filter: Optional[str], force_full: bool = False,
) -> List[str]:
    cmd = ["ffmpeg", "-y", "-i", input_file]
    if force_full or not video_ok or watermark_filter is not None:
        cmd += ["-c:v", video_encoder]
        if video_encoder == "libx264": cmd += ["-preset", preset, "-crf", str(crf)]
        elif video_encoder == "h264_nvenc": cmd += ["-preset", "p5", "-cq", str(crf)]
        elif video_encoder in ("h264_qsv", "h264_vaapi"): cmd += ["-global_quality", str(crf)]
        cmd += ["-pix_fmt", "yuv420p"]
        if watermark_filter:
            if watermark_filter.startswith("movie="): cmd += ["-filter_complex", watermark_filter, "-map", "[out]"]
            else: cmd += ["-vf", watermark_filter]
    else:
        cmd += ["-c:v", "copy"]

    if force_full or not audio_ok: cmd += ["-c:a", "aac", "-b:a", audio_bitrate, "-ar", audio_sample_rate]
    else: cmd += ["-c:a", "copy"]
    cmd += ["-movflags", "+faststart", output_file]
    return cmd

async def fix_for_instagram_v2(input_file: str, output_file: str, task_id: str, attempt: int) -> Tuple[str, dict]:
    probe = await asyncio.to_thread(probe_media, input_file)
    if not probe: raise RuntimeError("FFprobe failed. File may be corrupted.")

    force_full = attempt >= 2
    video_ok = video_stream_is_compatible(probe["video"]) and not force_full
    audio_ok = audio_stream_is_compatible(probe["audio"]) and not force_full

    hwaccel_enabled = config.get("ffmpeg.hwaccel_enabled", True) and attempt == 1
    base_crf = int(config.get("ffmpeg.base_crf", 20))
    if attempt >= 3:
        preset, crf, watermark_filter = "ultrafast", max(base_crf, 23), None
    else:
        preset = config.get("ffmpeg.preset", "medium")
        crf = compute_adaptive_crf(probe["video"], probe["duration"], probe["size_bytes"], base_crf) if config.get("ffmpeg.adaptive_crf", True) else base_crf
        watermark_filter = build_watermark_filter(config.get("watermark", {}))

    encoders_to_try = encoder_chain_for_attempt(attempt, hwaccel_enabled)
    last_error = "Unknown"

    for encoder in encoders_to_try:
        command = _build_ffmpeg_command(
            input_file, output_file, video_ok, audio_ok, encoder, crf, preset,
            config.get("ffmpeg.audio_bitrate", "192k"), config.get("ffmpeg.audio_sample_rate", "48000"),
            watermark_filter, force_full
        )
        logger.info(f"[{task_id}] Attempt {attempt} via {encoder}: {' '.join(command)}")
        ok, stderr = await _run_ffmpeg(command)
        if ok: return output_file, {"encoder": encoder, "crf": crf, "video_ok": video_ok, "audio_ok": audio_ok}
        last_error = diagnose_ffmpeg_error(stderr)
        logger.warning(f"[{task_id}] Encoder '{encoder}' failed: {last_error}")

    raise RuntimeError(last_error)

async def process_video_with_retry(input_file: str, task_id: str, status_cb) -> str:
    max_retries = int(config.get("max_retries", 3))
    output_file = input_file.rsplit(".", 1)[0] + "_fixed.mp4"
    errors = []

    for attempt in range(1, max_retries + 1):
        try:
            await status_cb(f"⚙️ Converting (attempt {attempt}/{max_retries})...")
            result_path, meta = await fix_for_instagram_v2(input_file, output_file, task_id, attempt)
            return result_path
        except RuntimeError as e:
            errors.append(f"Attempt {attempt}: {e}")
            if await asyncio.to_thread(os.path.exists, output_file): await asyncio.to_thread(os.remove, output_file)
            if attempt < max_retries: await asyncio.sleep(2 * attempt)

    raise RuntimeError(" | ".join(errors))

# ===================================================================
# ============================ GLOBAL STATE ===========================
# ===================================================================
app = Client("worker_bot_v2_session", api_id=API_ID, api_hash=API_HASH, bot_token=BOT_TOKEN)

task_queue: "asyncio.Queue[dict]" = asyncio.Queue()
current_task_id: Optional[str] = None
current_worker_task: Optional[asyncio.Task] = None
task_start_times: Dict[str, float] = {}
admin_progress_messages: Dict[str, int] = {}

class TaskTracker:
    def __init__(self):
        self._tasks = set()
        self.loop = None

    def create_task(self, coro, name=None):
        if self.loop is None: self.loop = asyncio.get_running_loop()
        task = self.loop.create_task(coro, name=name) if name else self.loop.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        return task

    async def cancel_and_wait_all(self):
        pending = [t for t in self._tasks if not t.done()]
        for t in pending: t.cancel()
        await asyncio.gather(*pending, return_exceptions=True)

task_tracker = TaskTracker()

async def send_admin_status(task_id: str, text: str, edit: bool = False):
    for admin_id in config.admin_ids:
        try:
            key = f"{admin_id}:{task_id}"
            if edit and key in admin_progress_messages:
                await app.edit_message_text(admin_id, admin_progress_messages[key], text)
            else:
                msg = await app.send_message(admin_id, text)
                admin_progress_messages[key] = msg.id
        except Exception: pass

async def admin_progress_callback(current, total, task_id, status_text):
    try:
        percentage = int(current * 100 / total) if total else 0
        if percentage % 10 == 0 or current == total or current == 0:
            bar = "█" * int(percentage / 5) + " " * (20 - int(percentage / 5))
            await send_admin_status(task_id, f"{status_text}\n`[{bar}] {percentage}%`", edit=True)
    except Exception: pass

async def update_conversion_heartbeat(task_id, status_text, stop_event: asyncio.Event):
    spinners = ["⢿", "⣻", "⣽", "⣾", "⣷", "⣯", "⣷", "⣾", "⣽", "⣻"]
    i = 0
    while not stop_event.is_set():
        try:
            await send_admin_status(task_id, f"{status_text} {spinners[i % len(spinners)]}", edit=True)
            i += 1
            await asyncio.sleep(2)
        except asyncio.CancelledError: break
        except Exception: break

async def cleanup_temp_files(paths: List[str]):
    for path in paths:
        if path:
            try:
                if await asyncio.to_thread(os.path.exists, path): await asyncio.to_thread(os.remove, path)
            except Exception: pass

class HealthHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        self.send_response(200)
        self.send_header("Content-type", "application/json")
        self.end_headers()
        self.wfile.write(json.dumps({
            "status": "running", "instance_id": WORKER_INSTANCE_ID,
            "current_task": current_task_id, "queue_size": task_queue.qsize()
        }).encode())
    def do_HEAD(self):
        self.send_response(200)
        self.end_headers()
    def log_message(self, *args): pass

def run_health_server():
    try: HTTPServer(("0.0.0.0", 8080), HealthHandler).serve_forever()
    except Exception: pass

# ===================================================================
# ========================== QUEUE WORKER =============================
# ===================================================================
async def queue_worker():
    global current_task_id, current_worker_task
    while True:
        item = await task_queue.get()
        current_task_id = item["task_id"]
        current_worker_task = asyncio.current_task()
        try:
            await process_task(item)
        except asyncio.CancelledError:
            logger.info(f"[WORKER] Task {current_task_id} was forcefully cancelled by admin.")
            await asyncio.to_thread(db_update_task, current_task_id, status=STATUS_FAILED, fail_reason="Cancelled by Admin.")
            await send_admin_status(current_task_id, f"🛑 Task `{current_task_id}` Cancelled successfully.", edit=True)
        except Exception as e:
            logger.exception(f"[QUEUE] Error processing {current_task_id}: {e}")
        finally:
            current_task_id = None
            current_worker_task = None
            task_queue.task_done()

async def process_task(item: dict):
    task_id, chat_id, message_id = item["task_id"], item["chat_id"], item["message_id"]
    task_data = await asyncio.to_thread(db_claim_task, task_id)
    if not task_data: return

    user_id = task_data.get("user_id", "Unknown")
    task_start_times[task_id] = time.time()

    async def status(text: str, edit: bool = True):
        await send_admin_status(task_id, f"👤 **Task:** `{task_id}`\n**User:** `{user_id}`\n**Status:** {text}", edit=edit)

    await status("📥 Downloading...", edit=False)
    
    try:
        if item.get("media_group_id"): media_messages = await app.get_media_group(chat_id, message_id)
        else: media_messages = [await app.get_messages(chat_id, message_id)]
    except Exception: media_messages = []

    if not media_messages:
        await asyncio.to_thread(db_update_task, task_id, status=STATUS_FAILED, fail_reason="Source media unavailable.")
        await status("❌ Failed — source media unavailable.")
        return

    files_to_clean = []
    converted_paths = []
    stop_heartbeat = asyncio.Event()
    heartbeat_task = None

    try:
        for i, media_msg in enumerate(media_messages):
            is_video_file = bool(media_msg.video) or (media_msg.document and "video" in (media_msg.document.mime_type or ""))
            dl_status = f"📥 Downloading file {i + 1}/{len(media_messages)}..."
            await status(dl_status)
            
            download_path = await app.download_media(media_msg, progress=admin_progress_callback, progress_args=(task_id, dl_status))
            files_to_clean.append(download_path)

            if is_video_file:
                conv_status = f"⚙️ Converting file {i + 1}/{len(media_messages)}..."
                await status(conv_status)
                stop_heartbeat.clear()
                heartbeat_task = task_tracker.create_task(update_conversion_heartbeat(task_id, conv_status, stop_heartbeat))
                try:
                    converted_path = await process_video_with_retry(download_path, task_id, lambda t: status(t))
                finally:
                    stop_heartbeat.set()
                converted_paths.append(converted_path)
                files_to_clean.append(converted_path)
            else:
                converted_paths.append(download_path)

        await status("📤 Uploading back to channel...")
        await upload_result(task_id, converted_paths)

        # FIXED RACE CONDITION: DO NOT UPDATE DB STATUS HERE. HANDLERS.PY TAKES OVER NOW.
        elapsed = time.time() - task_start_times.get(task_id, time.time())
        await status(f"✔️ Conversion Finished in {elapsed:.1f}s.")
        logger.info(f"[WORKER] Task {task_id} completed and sent back in {elapsed:.1f}s.")

    except asyncio.CancelledError:
        raise
    except Exception as e:
        reason = str(e) if isinstance(e, RuntimeError) else diagnose_ffmpeg_error(str(e))
        await asyncio.to_thread(db_update_task, task_id, status=STATUS_FAILED, fail_reason=reason, retry_count=int(config.get("max_retries", 3)))
        await status(f"❌ Failed.\n**Reason:** `{reason}`")
    finally:
        stop_heartbeat.set()
        await cleanup_temp_files(files_to_clean)
        task_start_times.pop(task_id, None)

async def upload_result(task_id: str, converted_paths: List[str]):
    channel_id = config.worker_channel_id or int(os.getenv("WORKER_CHANNEL_ID", "0"))
    if not channel_id:
        raise RuntimeError("Worker channel ID is missing.")
        
    last_exc = None
    for attempt in range(1, 4):
        try:
            if len(converted_paths) > 1:
                media_group = [InputMediaVideo(p) if p.endswith((".mp4", ".mov", ".mkv")) else InputMediaPhoto(p) for p in converted_paths]
                sent = await app.send_media_group(channel_id, media_group)
                await app.send_message(channel_id, f"done_{task_id}", reply_to_message_id=sent[-1].id)
            else:
                path = converted_paths[0]
                if path.endswith((".mp4", ".mov", ".mkv")): sent = await app.send_video(channel_id, path)
                else: sent = await app.send_photo(channel_id, path)
                await app.send_message(channel_id, f"done_{task_id}", reply_to_message_id=sent.id)
            return
        except FloodWait as e:
            await asyncio.sleep(e.value)
            last_exc = e
        except RPCError as e:
            last_exc = e
            await asyncio.sleep(2 * attempt)
    raise RuntimeError(f"Upload failed after 3 attempts: {last_exc}")

async def recover_stuck_tasks():
    stuck = await asyncio.to_thread(db_find_stuck_tasks, 10)
    if not stuck: return
    for task in stuck:
        await asyncio.to_thread(db_update_task, task["_id"], status=STATUS_FAILED, fail_reason="Worker restarted. Please resubmit.")
    for admin_id in config.admin_ids:
        try: await app.send_message(admin_id, f"⚠️ **Recovered {len(stuck)} stuck task(s)**\nThey were marked failed.")
        except Exception: pass

# ===================================================================
# ========================= TELEGRAM HANDLERS ==========================
# ===================================================================

@app.on_message(filters.text)
async def receive_task_handler(client, message: Message):
    """
    100% Foolproof Task Receiver.
    Bypasses Pyrogram's channel/filter bugs by analyzing EVERY text message.
    If it's a valid DB task, it processes it. Period.
    """
    if not message.reply_to_message_id: return
    
    task_id = message.text.strip()
    if not task_id or task_id.startswith("done_"): return

    # Regex validation to ensure it looks like a task ID
    if not re.match(r"^[a-zA-Z0-9_]+$", task_id): return

    task_data = await asyncio.to_thread(db_get_task, task_id)
    if not task_data or task_data.get("status") != STATUS_PENDING: return

    replied = message.reply_to_message
    if not replied:
        try:
            replied = await client.get_messages(message.chat.id, message.reply_to_message_id)
        except Exception:
            return

    if not replied: return

    await task_queue.put({
        "task_id": task_id, "chat_id": message.chat.id,
        "message_id": replied.id, "media_group_id": replied.media_group_id,
    })
    logger.info(f"[WORKER] Task {task_id} enqueued. Queue size: {task_queue.qsize()}")

def main_menu_markup() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📊 Stats", callback_data="menu_stats"), InlineKeyboardButton("⚙️ Settings", callback_data="menu_settings")],
        [InlineKeyboardButton("🎨 Watermark", callback_data="menu_watermark"), InlineKeyboardButton("🗑️ Clear Queue", callback_data="menu_clearqueue")],
        [InlineKeyboardButton("🛑 Cancel Active Task", callback_data="menu_cancel_current")],
        [InlineKeyboardButton("🔄 Restart Worker", callback_data="menu_restart")],
    ])

def back_markup() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back", callback_data="menu_back")]])

def confirm_markup(action: str) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([[InlineKeyboardButton("✅ Yes", callback_data=f"confirm_{action}"), InlineKeyboardButton("❌ No", callback_data="menu_back")]])

@app.on_message(filters.command("start") & admin_only)
async def start_cmd(_, message: Message):
    await message.reply("🤖 **Instagram Worker Bot — Admin Panel**\n\nChoose an option below:", reply_markup=main_menu_markup())

async def build_stats_text() -> str:
    db_stats = await asyncio.to_thread(db_task_stats)
    active = f"`{current_task_id}`" if current_task_id else "None"
    return (
        "📊 **Worker Stats**\n\n"
        f"**Instance:** `{WORKER_INSTANCE_ID}`\n"
        f"**Queue size:** `{task_queue.qsize()}`\n"
        f"**Currently processing:** {active}\n\n"
        f"**Tasks in DB**\n"
        f"⏳ Pending: `{db_stats.get(STATUS_PENDING, 0)}`\n"
        f"⚙️ Converting: `{db_stats.get(STATUS_CONVERTING, 0)}`\n"
        f"✅ Converted: `{db_stats.get(STATUS_CONVERTED, 0)}`\n"
        f"❌ Failed: `{db_stats.get(STATUS_FAILED, 0)}`\n\n"
        f"**System:** CPU `{psutil.cpu_percent(interval=0.1)}%` | RAM `{psutil.virtual_memory().percent}%`\n"
    )

@app.on_message(filters.command("stats") & admin_only)
async def stats_cmd(_, message: Message):
    await message.reply(await build_stats_text())

def build_settings_text() -> str:
    fcfg, wcfg = config.get("ffmpeg", {}), config.get("watermark", {})
    return (
        "⚙️ **Current Settings**\n"
        f"Worker channel: `{config.worker_channel_id}`\nMax retries: `{config.get('max_retries')}`\n\n"
        f"**FFmpeg:** HW accel: `{fcfg.get('hwaccel_enabled')}` | CRF: `{fcfg.get('base_crf')}`\n"
        f"**Watermark:** Enabled: `{wcfg.get('enabled')}`\n\n"
        "Use `/setconfig <key.path> <value>` to change."
    )

@app.on_message(filters.command("setconfig") & admin_only)
async def setconfig_cmd(_, message: Message):
    parts = message.text.split(maxsplit=2)
    if len(parts) < 3: return await message.reply("Usage: `/setconfig <key.path> <value>`")
    raw_val = parts[2]
    val = raw_val.lower() == "true" if raw_val.lower() in ("true", "false") else (int(raw_val) if raw_val.isdigit() else raw_val)
    await config.set(parts[1], val)
    await message.reply(f"✅ `{parts[1]}` updated to `{val}`.")

async def drain_queue() -> int:
    count = 0
    while not task_queue.empty():
        try:
            item = task_queue.get_nowait()
            task_queue.task_done()
            await asyncio.to_thread(db_update_task, item["task_id"], status=STATUS_FAILED, fail_reason="Cleared from queue by admin.")
            count += 1
        except asyncio.QueueEmpty: break
    return count

@app.on_callback_query()
async def callback_dispatch(_, cq: CallbackQuery):
    if not is_admin(cq.from_user.id): return await cq.answer("Not authorized.", show_alert=True)
    data = cq.data
    try:
        if data == "menu_back": await cq.message.edit_text("🤖 **Admin Panel**\n\nChoose an option:", reply_markup=main_menu_markup())
        elif data == "menu_stats": await cq.message.edit_text(await build_stats_text(), reply_markup=back_markup())
        elif data == "menu_settings": await cq.message.edit_text(build_settings_text(), reply_markup=back_markup())
        elif data == "menu_watermark":
            toggle = "🔴 Disable" if config.get("watermark.enabled") else "🟢 Enable"
            kb = InlineKeyboardMarkup([[InlineKeyboardButton(toggle, callback_data="wm_toggle")], [InlineKeyboardButton("⬅️ Back", callback_data="menu_back")]])
            await cq.message.edit_text(f"🎨 **Watermark**\nEnabled: `{config.get('watermark.enabled')}`", reply_markup=kb)
        elif data == "wm_toggle":
            await config.set("watermark.enabled", not config.get("watermark.enabled", False))
            await cq.answer("Watermark toggled.")
            await callback_dispatch(_, CallbackQuery(id=cq.id, from_user=cq.from_user, message=cq.message, data="menu_watermark", chat_instance=""))
        elif data == "menu_clearqueue": await cq.message.edit_text(f"🗑️ Clear `{task_queue.qsize()}` pending tasks?", reply_markup=confirm_markup("clearqueue"))
        elif data == "confirm_clearqueue": await cq.message.edit_text(f"✅ Cleared `{await drain_queue()}` pending task(s).", reply_markup=back_markup())
        elif data == "menu_cancel_current":
            if current_task_id: await cq.message.edit_text(f"🛑 Force kill active task `{current_task_id}`?", reply_markup=confirm_markup("cancel_current"))
            else: await cq.answer("No task running right now.", show_alert=True)
        elif data == "confirm_cancel_current":
            if current_worker_task and not current_worker_task.done():
                current_worker_task.cancel()
                await cq.message.edit_text("✅ Task process successfully killed.", reply_markup=back_markup())
            else:
                await cq.answer("No task is running.", show_alert=True)
        elif data == "menu_restart": await cq.message.edit_text("🔄 Restart worker bot?", reply_markup=confirm_markup("restart"))
        elif data == "confirm_restart": sys.exit(0)
    except MessageNotModified: pass
    except Exception as e: await cq.answer(f"Error: {e}", show_alert=True)

# ===================================================================
# ============================ STARTUP ================================
# ===================================================================
async def start_bot():
    global mongo, db
    try:
        mongo = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        db = mongo[DB_NAME]
    except Exception as e: sys.exit(1)

    await config.load()
    if not config.worker_channel_id: sys.exit(1)

    await asyncio.to_thread(detect_hwaccel_encoders)
    threading.Thread(target=run_health_server, daemon=True).start()

    await app.start()
    task_tracker.loop = asyncio.get_running_loop()

    await recover_stuck_tasks()
    task_tracker.create_task(queue_worker(), name="queue_worker")

    logger.info(f"Worker listening on channel {config.worker_channel_id}.")
    await idle()

    await task_tracker.cancel_and_wait_all()
    await app.stop()
    if mongo: mongo.close()

if __name__ == "__main__":
    app.run(start_bot())
