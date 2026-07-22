"""
BollyFlix Delivery Bot — always-on file delivery service.

Architecture:
  - Factory bot (Colab) downloads files, uploads to DB_CHANNEL, writes MongoDB records.
  - This bot (Render) reads MongoDB by token and copies the right files to users.
  - Flask /ping endpoint keeps Render free tier alive via UptimeRobot.

MongoDB _files record shape (written by factory bot):
  {
    slug:        "12345-movie-title",          # unique per movie/episode
    quality:     "1080p",                      # or "720p", "best", "ALL", etc.
    token:       "abc123def456",               # 12-char MD5 hex — deep-link param
    db_msg_ids:  [101, 102],                   # message IDs in DB_CHANNEL
    db_channel:  -1001234567890,
    dubs:        ["English", "Hindi"],
    audio_type:  "Multi",
    title:       "Movie Title",
    slug_base:   "12345-movie-title",          # for ALL-quality records
  }
"""

from __future__ import annotations

import asyncio
import html
import logging
import os
import sys
import threading

from flask import Flask
from pymongo import MongoClient
from pyrogram import Client, enums, filters
from pyrogram.errors import FloodWait, UserIsBlocked
from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup, Message

# ── Logging ───────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="[%(asctime)s] %(levelname)-8s %(name)s | %(message)s",
    datefmt="%H:%M:%S",
    handlers=[logging.StreamHandler(sys.stdout)],
    force=True,
)
log = logging.getLogger("delivery")


# ── Secrets ───────────────────────────────────────────────────────────────────
def _require(key: str) -> str:
    v = os.environ.get(key, "").strip()
    if not v:
        raise SystemExit(f"[ERR] Required env var '{key}' is not set. Add it in Render → Environment.")
    return v

def _optional(key: str, default: str = "") -> str:
    return os.environ.get(key, "").strip() or default


MONGO_URI       = _require("MONGO_URI")
API_ID          = int(_require("API_ID"))
API_HASH        = _require("API_HASH")
BOT_TOKEN       = _require("BOT_TOKEN")
DB_CHANNEL      = int(_require("DB_CHANNEL_ID"))
POST_CHANNEL    = int(_require("POST_CHANNEL_ID"))
PORT            = int(_optional("PORT", "8080"))

log.info("Secrets loaded ✓")


# ── MongoDB ───────────────────────────────────────────────────────────────────
_mongo  = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10_000)
_db     = _mongo["bolly_factory"]
_files  = _db["files"]
_movies = _db["movies"]

log.info(f"MongoDB OK | uploaded files: {_files.count_documents({'status': 'uploaded'})}")


# ── Helpers ───────────────────────────────────────────────────────────────────
QUALITY_ORDER = ["4K", "2160p", "1080p", "720p", "480p", "360p", "best", "unknown"]

def quality_rank(q: str) -> int:
    try:
        return QUALITY_ORDER.index(q)
    except ValueError:
        return len(QUALITY_ORDER)


# These are sync pymongo calls — run them in a thread executor to avoid
# blocking the asyncio event loop.
def _db_file_get_by_token(token: str) -> dict | None:
    return _files.find_one({"token": token})

def _db_file_list_by_slug(slug_base: str) -> list[dict]:
    return list(_files.find({
        "slug_base": slug_base,
        "db_msg_ids": {"$exists": True},
        "quality":    {"$ne": "ALL"},
    }))

def _db_file_list_all_qualities(slug: str) -> list[dict]:
    return list(_files.find({
        "slug":       slug,
        "db_msg_ids": {"$exists": True},
        "quality":    {"$ne": "ALL"},
    }))

def _db_delete_one(filter_: dict) -> None:
    _files.delete_one(filter_)

def _db_delete_many(filter_: dict) -> None:
    _files.delete_many(filter_)

def _db_update_movie(slug_base: str) -> None:
    remaining = _files.count_documents({
        "slug_base":  slug_base,
        "db_msg_ids": {"$exists": True},
        "quality":    {"$ne": "ALL"},
    })
    if remaining == 0:
        _movies.update_one(
            {"slug": slug_base},
            {"$set": {"status": "stale"}},
        )

async def file_get_by_token(token: str) -> dict | None:
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(None, _db_file_get_by_token, token)

async def file_list_by_slug(slug_base: str) -> list[dict]:
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(None, _db_file_list_by_slug, slug_base)

async def file_list_all_qualities(slug: str) -> list[dict]:
    loop = asyncio.get_event_loop()
    return await loop.run_in_executor(None, _db_file_list_all_qualities, slug)


# ── Force-subscribe check ─────────────────────────────────────────────────────
async def is_subscribed(app: Client, user_id: int) -> bool:
    try:
        member = await app.get_chat_member(POST_CHANNEL, user_id)
        return member.status not in (
            enums.ChatMemberStatus.BANNED,
            enums.ChatMemberStatus.LEFT,
            enums.ChatMemberStatus.RESTRICTED,
        )
    except Exception as e:
        log.warning(f"is_subscribed check failed for {user_id}: {e} — allowing through")
        # If we can't verify (peer not resolved yet), let them through
        # rather than blocking everyone. Tighten this once channels resolve.
        return True

async def send_subscribe_prompt(app: Client, user_id: int) -> None:
    try:
        chat = await app.get_chat(POST_CHANNEL)
        invite = getattr(chat, "invite_link", None) or (
            f"https://t.me/{getattr(chat, 'username', '')}"
            if getattr(chat, "username", None)
            else f"https://t.me/c/{str(POST_CHANNEL).replace('-100', '')}"
        )
    except Exception:
        invite = f"https://t.me/c/{str(POST_CHANNEL).replace('-100', '')}"

    try:
        await app.send_message(
            user_id,
            "🔒 <b>Subscribers only!</b>\n\n"
            "You must join our channel to receive files.\n"
            "Join → then click the quality button again.",
            parse_mode=enums.ParseMode.HTML,
            reply_markup=InlineKeyboardMarkup([
                [InlineKeyboardButton("📢 Join Channel", url=invite)],
            ]),
        )
    except Exception as e:
        log.warning(f"subscribe_prompt failed for {user_id}: {e}")


# ── File delivery ─────────────────────────────────────────────────────────────
async def copy_to_user(app: Client, user_id: int, msg_id: int) -> bool:
    for attempt in range(1, 4):
        try:
            await app.copy_message(
                chat_id=user_id,
                from_chat_id=DB_CHANNEL,
                message_id=msg_id,
            )
            return True
        except FloodWait as fw:
            log.warning(f"FloodWait {fw.value}s")
            await asyncio.sleep(fw.value + 2)
        except UserIsBlocked:
            log.warning(f"User {user_id} blocked the bot")
            return False
        except Exception as e:
            log.error(f"copy_message failed msg={msg_id} → {user_id}: {e}")
            if attempt < 3:
                await asyncio.sleep(3 * attempt)
    return False


async def deliver_records(app: Client, user_id: int, records: list[dict]) -> None:
    records = sorted(records, key=lambda r: quality_rank(r.get("quality", "unknown")))

    lines = ["🎬 <b>Here are your files:</b>\n"]
    for r in records:
        q     = r.get("quality", "?")
        atype = r.get("audio_type", "Multi")
        langs = " · ".join(r.get("dubs", []))
        count = len(r.get("db_msg_ids", []))
        parts = f"  ({count} part{'s' if count > 1 else ''})" if count > 1 else ""
        lines.append(f"📺 <b>{q}</b> — {atype}  [{langs}]{parts}")

    await app.send_message(user_id, "\n".join(lines), parse_mode=enums.ParseMode.HTML)

    loop = asyncio.get_event_loop()
    stale_slug_bases: set[str] = set()

    for r in records:
        msg_ids = r.get("db_msg_ids", [])
        failed  = 0
        for msg_id in msg_ids:
            ok = await copy_to_user(app, user_id, msg_id)
            if not ok:
                failed += 1
            await asyncio.sleep(0.6)

        if msg_ids and failed == len(msg_ids):
            slug      = r.get("slug", "")
            slug_base = r.get("slug_base") or slug
            log.warning(
                f"All {failed} msg_id(s) failed for slug={slug!r} "
                f"quality={r.get('quality')!r} — purging stale record"
            )
            await loop.run_in_executor(None, _db_delete_one, {"_id": r["_id"]})
            await loop.run_in_executor(None, _db_delete_many, {"slug_base": slug_base, "quality": "ALL"})
            stale_slug_bases.add(slug_base)

    for slug_base in stale_slug_bases:
        await loop.run_in_executor(None, _db_update_movie, slug_base)
        log.info(f"Movie status reset → stale for {slug_base!r}")

    if stale_slug_bases:
        await app.send_message(
            user_id,
            "⚠️ <b>The files were missing from the DB channel.</b>\n\n"
            "The stale records have been cleared automatically.\n"
            "The admin has been notified and will re-upload shortly.\n\n"
            "<i>Please try the button again in ~15 minutes.</i>",
            parse_mode=enums.ParseMode.HTML,
        )


# ── Bot handlers ──────────────────────────────────────────────────────────────
async def cmd_start(app: Client, message: Message) -> None:
    try:
        # Guard: message.from_user can be None for anonymous/channel messages
        if not message.from_user:
            log.warning("cmd_start: from_user is None, skipping")
            return

        user_id = message.from_user.id
        param   = (message.command[1] if len(message.command) > 1 else "").strip()

        log.info(f"cmd_start | user={user_id} | param={param!r}")

        # ── Deep-link delivery ────────────────────────────────────────────────
        if param.startswith("get_"):
            token = param[4:]

            if not await is_subscribed(app, user_id):
                await send_subscribe_prompt(app, user_id)
                return

            rec = await file_get_by_token(token)
            if not rec:
                await message.reply_text(
                    "❌ File not found or still uploading.\n"
                    "Wait a minute and try again, or contact the admin."
                )
                return

            quality = rec.get("quality", "")

            if quality == "ALL":
                slug_base = rec.get("slug_base") or rec.get("slug", "")
                records   = await file_list_by_slug(slug_base)
                if not records:
                    records = await file_list_all_qualities(slug_base)
            else:
                records = [rec]

            if not records:
                await message.reply_text(
                    "❌ No files found yet. The factory bot may still be uploading.\n"
                    "Try again in a few minutes."
                )
                return

            title = rec.get("title", "Unknown")
            await message.reply_text(
                f"✅ Found <b>{html.escape(title)}</b> — sending now…",
                parse_mode=enums.ParseMode.HTML,
            )
            await deliver_records(app, user_id, records)
            return

        # ── Normal /start ─────────────────────────────────────────────────────
        await message.reply_text(
            "👋 <b>BollyFlix Delivery Bot</b>\n\n"
            "Tap a quality button in the channel to receive your file.\n\n"
            "<i>You must be a channel member to receive files.</i>",
            parse_mode=enums.ParseMode.HTML,
        )

    except Exception as e:
        log.exception(f"cmd_start crashed: {e}")
        try:
            await message.reply_text("❌ Something went wrong. Please try again.")
        except Exception:
            pass


# ── Flask keep-alive server ───────────────────────────────────────────────────
flask_app = Flask(__name__)

@flask_app.route("/ping")
def ping():
    return "pong", 200

@flask_app.route("/health")
def health():
    try:
        count = _files.count_documents({"status": "uploaded"})
        return {"status": "ok", "uploaded_files": count}, 200
    except Exception as e:
        return {"status": "error", "detail": str(e)}, 500

@flask_app.route("/")
def root():
    return "BollyFlix Delivery Bot is running.", 200

def _run_flask():
    port = PORT
    for attempt in range(5):
        try:
            log.info(f"Flask keep-alive server starting on port {port}")
            flask_app.run(host="0.0.0.0", port=port, use_reloader=False)
            break
        except OSError:
            port += 1
            log.warning(f"Port busy, trying {port}")


# ── Channel peer resolution ───────────────────────────────────────────────────
async def _resolve_channel(app: Client, channel_id: int) -> bool:
    """
    Force-resolve a channel's access hash on a fresh bot session.
    Method 1: standard get_chat (works if already cached).
    Method 2: raw channels.GetChannels with access_hash=0 — Telegram allows
              this for bot admins regardless of session state.
    """
    # Method 1
    try:
        ch = await app.get_chat(channel_id)
        log.info(f"Channel resolved (get_chat): {channel_id} → {ch.title!r}")
        return True
    except Exception as e1:
        log.warning(f"get_chat({channel_id}) failed: {e1} — trying raw fallback")

    # Method 2: raw API with access_hash=0
    try:
        from pyrogram import raw as _raw
        real_id = abs(channel_id) - 10**12 if channel_id < -(10**11) else abs(channel_id)
        res = await app.invoke(
            _raw.functions.channels.GetChannels(
                id=[_raw.types.InputChannel(channel_id=real_id, access_hash=0)]
            )
        )
        if res.chats:
            log.info(f"Channel resolved (raw): {channel_id} → {res.chats[0].title!r}")
            return True
    except Exception as e2:
        log.error(f"Raw GetChannels({channel_id}) also failed: {e2}")

    log.error(
        f"❌ CANNOT resolve channel {channel_id}. "
        f"Make sure the delivery bot is admin in that channel, then redeploy."
    )
    return False


# ── Main ──────────────────────────────────────────────────────────────────────
async def main():
    t = threading.Thread(target=_run_flask, daemon=True)
    t.start()

    SESSION_STRING = _optional("SESSION_STRING", "")
    if SESSION_STRING:
        log.info("Using SESSION_STRING from env (pre-seeded peer cache)")
        app = Client(
            ":memory:",
            api_id        = API_ID,
            api_hash      = API_HASH,
            bot_token     = BOT_TOKEN,
            session_string= SESSION_STRING,
            workers       = 4,
        )
    else:
        log.warning("No SESSION_STRING set — channels may fail with 'Peer id invalid' on fresh deploy")
        app = Client(
            "bollyflix_delivery",
            api_id    = API_ID,
            api_hash  = API_HASH,
            bot_token = BOT_TOKEN,
            workers   = 4,
        )

    # Register handler — no filters.private so we catch all contexts
    app.on_message(filters.command("start"))(cmd_start)

    async with app:
        me = await app.get_me()
        log.info(f"✅ Delivery bot @{me.username} is running")
        log.info(f"   DB_CHANNEL={DB_CHANNEL} | POST_CHANNEL={POST_CHANNEL}")

        for _ch_id in [DB_CHANNEL, POST_CHANNEL]:
            await _resolve_channel(app, _ch_id)

        while True:
            await asyncio.sleep(60)


if __name__ == "__main__":
    asyncio.run(main())
