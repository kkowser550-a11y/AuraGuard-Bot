import asyncio
import html as _html_mod
import io
import os
import re
import signal
import sqlite3
import threading
import time
from datetime import datetime, timedelta
import httpx
import pytz
from PIL import Image, ImageDraw, ImageFont, ImageFilter
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.constants import ChatMemberStatus
from telegram.ext import (
    ApplicationBuilder,
    CommandHandler,
    MessageHandler,
    CallbackQueryHandler,
    ChatMemberHandler,
    AIORateLimiter,
    filters,
    ContextTypes,
)

# ==========================================
# CONFIGURATION & SECRET PASSCODE (DARK MODE)
# ==========================================
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
SUPER_ADMIN_IDS = {
    int(x.strip())
    for x in os.getenv("SUPER_ADMIN_IDS", "").split(",")
    if x.strip().lstrip("-").isdigit()
}
SECRET_PASSCODE = os.getenv("SECRET_PASSCODE", "122212").strip()

DEFAULT_OWNER_NAME = os.getenv("DEFAULT_OWNER_NAME", "Group Owner").strip()
DEFAULT_OWNER_LINK = os.getenv("DEFAULT_OWNER_LINK", "https://t.me/telegram").strip()
DEFAULT_VIBE_TEXT = os.getenv(
    "DEFAULT_VIBE_TEXT",
    "Hope you find good vibes,\nnew friends, and lots of\nfun here!",
)
DEFAULT_BG_PATH = os.getenv("DEFAULT_BG_PATH", "backgrounds/default_bg.png").strip()
DB_PATH = os.getenv("DB_PATH", "data/welcome_bot.db").strip()

DEFAULT_PLAN_DAYS = int(os.getenv("DEFAULT_PLAN_DAYS", "0"))

AVATAR_SEMAPHORE = asyncio.Semaphore(30)
DB_LOCK = threading.Lock()
_DB_CONN: sqlite3.Connection | None = None

# ==========================================
# IN-MEMORY FAST CACHES (TTL)
# ==========================================
_SETTINGS_CACHE: dict[int, tuple[float, dict]] = {}
_FILTERS_CACHE: dict[int, tuple[float, list[tuple[str, str]]]] = {}
_ADMIN_CACHE: dict[tuple[int, int], tuple[float, bool]] = {}
_USER_SEEN_CACHE: dict[int, float] = {}
_FONT_CACHE: dict[int, ImageFont.FreeTypeFont | ImageFont.ImageFont] = {}
_HTTP_CLIENT: httpx.AsyncClient | None = None

CACHE_TTL = 45.0


def get_http_client() -> httpx.AsyncClient:
    global _HTTP_CLIENT
    if _HTTP_CLIENT is None or _HTTP_CLIENT.is_closed:
        _HTTP_CLIENT = httpx.AsyncClient(
            timeout=httpx.Timeout(8.0, connect=4.0),
            limits=httpx.Limits(max_connections=50, max_keepalive_connections=20),
        )
    return _HTTP_CLIENT


def ensure_parent_dir(path: str):
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)


# ---------------- PERSISTENT FAST SQLITE (WAL) ----------------
def get_conn() -> sqlite3.Connection:
    global _DB_CONN
    if _DB_CONN is None:
        ensure_parent_dir(DB_PATH)
        _DB_CONN = sqlite3.connect(DB_PATH, timeout=30, check_same_thread=False)
        _DB_CONN.execute("PRAGMA journal_mode=WAL;")
        _DB_CONN.execute("PRAGMA synchronous=NORMAL;")
        _DB_CONN.execute("PRAGMA temp_store=MEMORY;")
        _DB_CONN.execute("PRAGMA cache_size=-16000;")
    return _DB_CONN


def init_db():
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS groups (
                chat_id INTEGER PRIMARY KEY,
                chat_title TEXT,
                welcome_enabled INTEGER DEFAULT 1,
                delete_after_mins INTEGER DEFAULT 0,
                owner_name TEXT,
                owner_link TEXT,
                vibe_text TEXT,
                timezone TEXT DEFAULT 'Asia/Dhaka',
                bg_path TEXT,
                card_theme TEXT DEFAULT 'google_premium',
                anti_link INTEGER DEFAULT 0,
                warn_limit INTEGER DEFAULT 3,
                rules_text TEXT DEFAULT 'Be respectful, no spam, and follow group guidelines.',
                is_premium INTEGER DEFAULT 1,
                premium_until TEXT DEFAULT '',
                welcome_count INTEGER DEFAULT 0
            )
            """
        )
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS known_users (
                user_id INTEGER PRIMARY KEY,
                full_name TEXT,
                username TEXT,
                last_seen TEXT
            )
            """
        )
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS warns (
                chat_id INTEGER,
                user_id INTEGER,
                warn_count INTEGER DEFAULT 0,
                PRIMARY KEY (chat_id, user_id)
            )
            """
        )
        c.execute(
            """
            CREATE TABLE IF NOT EXISTS filters (
                chat_id INTEGER,
                trigger TEXT,
                reply_text TEXT,
                PRIMARY KEY (chat_id, trigger)
            )
            """
        )
        c.execute("CREATE INDEX IF NOT EXISTS idx_groups_chat_id ON groups(chat_id);")
        c.execute("CREATE INDEX IF NOT EXISTS idx_users_id ON known_users(user_id);")
        c.execute("CREATE INDEX IF NOT EXISTS idx_users_uname ON known_users(username);")
        conn.commit()


def record_known_user(user):
    if not user or getattr(user, "is_bot", False):
        return
    now = time.monotonic()
    last_write = _USER_SEEN_CACHE.get(user.id, 0.0)
    if now - last_write < 120.0:
        return
    _USER_SEEN_CACHE[user.id] = now
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute(
            """
            INSERT INTO known_users (user_id, full_name, username, last_seen)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(user_id) DO UPDATE SET
                full_name = excluded.full_name,
                username = excluded.username,
                last_seen = excluded.last_seen
            """,
            (user.id, user.full_name or "", user.username or "", datetime.utcnow().isoformat()),
        )
        conn.commit()


def get_all_known_user_ids() -> list[int]:
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute("SELECT user_id FROM known_users")
        rows = c.fetchall()
    return [r[0] for r in rows]


def get_bot_stats() -> dict:
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute("SELECT COUNT(*) FROM known_users")
        user_cnt = c.fetchone()[0] or 0
        c.execute("SELECT COUNT(*) FROM groups")
        group_cnt = c.fetchone()[0] or 0
        c.execute("SELECT COALESCE(SUM(welcome_count), 0) FROM groups")
        wel_cnt = c.fetchone()[0] or 0
        c.execute("SELECT chat_id, chat_title, welcome_count FROM groups ORDER BY rowid DESC LIMIT 25")
        recent_groups = c.fetchall()
    return {
        "users": user_cnt,
        "groups": group_cnt,
        "welcomes": wel_cnt,
        "recent_groups": recent_groups,
    }


def _default_expiry_iso() -> str:
    if DEFAULT_PLAN_DAYS <= 0:
        return ""
    return (datetime.utcnow() + timedelta(days=DEFAULT_PLAN_DAYS)).isoformat()


def ensure_group(chat_id: int, chat_title: str = "Group"):
    if chat_id in _SETTINGS_CACHE and (time.monotonic() - _SETTINGS_CACHE[chat_id][0] < CACHE_TTL):
        return
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute("SELECT chat_id, chat_title FROM groups WHERE chat_id = ?", (chat_id,))
        row = c.fetchone()
        if not row:
            c.execute(
                """
                INSERT INTO groups (
                    chat_id, chat_title, welcome_enabled, delete_after_mins,
                    owner_name, owner_link, vibe_text, timezone, bg_path,
                    card_theme, anti_link, warn_limit, rules_text,
                    is_premium, premium_until, welcome_count
                ) VALUES (?, ?, 1, 0, ?, ?, ?, 'Asia/Dhaka', ?, 'google_premium', 0, 3, ?, 1, ?, 0)
                """,
                (
                    chat_id,
                    chat_title,
                    DEFAULT_OWNER_NAME,
                    DEFAULT_OWNER_LINK,
                    DEFAULT_VIBE_TEXT,
                    DEFAULT_BG_PATH,
                    "Be respectful, no spam, and follow group guidelines.",
                    _default_expiry_iso(),
                ),
            )
            conn.commit()
        elif chat_title and chat_title != "Group" and row[1] != chat_title:
            c.execute("UPDATE groups SET chat_title = ? WHERE chat_id = ?", (chat_title, chat_id))
            conn.commit()


def is_group_premium_active(row_dict: dict) -> bool:
    if DEFAULT_PLAN_DAYS <= 0:
        return True
    if not row_dict.get("is_premium", 1):
        return False
    exp = row_dict.get("premium_until") or ""
    if not exp:
        return True
    try:
        dt = datetime.fromisoformat(exp)
        return datetime.utcnow() <= dt
    except Exception:
        return True


def get_group_settings(chat_id: int, chat_title: str = "Group") -> dict:
    now = time.monotonic()
    cached = _SETTINGS_CACHE.get(chat_id)
    if cached and (now - cached[0] < CACHE_TTL):
        if chat_title and chat_title != "Group" and cached[1].get("chat_title") != chat_title:
            cached[1]["chat_title"] = chat_title
        return cached[1]

    ensure_group(chat_id, chat_title)
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute(
            """
            SELECT chat_title, welcome_enabled, delete_after_mins, owner_name,
                   owner_link, vibe_text, timezone, bg_path, card_theme,
                   anti_link, warn_limit, rules_text, is_premium, premium_until, welcome_count
            FROM groups WHERE chat_id = ?
            """,
            (chat_id,),
        )
        r = c.fetchone()

    data = {
        "chat_title": (r[0] if r and r[0] else chat_title),
        "welcome_enabled": bool(r[1]) if r else True,
        "delete_after_mins": (r[2] or 0) if r else 0,
        "owner_name": (r[3] or DEFAULT_OWNER_NAME) if r else DEFAULT_OWNER_NAME,
        "owner_link": (r[4] or DEFAULT_OWNER_LINK) if r else DEFAULT_OWNER_LINK,
        "vibe_text": (r[5] or DEFAULT_VIBE_TEXT) if r else DEFAULT_VIBE_TEXT,
        "timezone": (r[6] or "Asia/Dhaka") if r else "Asia/Dhaka",
        "bg_path": (r[7] or DEFAULT_BG_PATH) if r else DEFAULT_BG_PATH,
        "card_theme": (r[8] or "google_premium") if r else "google_premium",
        "anti_link": bool(r[9]) if r else False,
        "warn_limit": (r[10] or 3) if r else 3,
        "rules_text": (r[11] or "Be respectful, no spam, and follow group guidelines.") if r else "Be respectful, no spam, and follow group guidelines.",
        "is_premium": bool(r[12]) if r else True,
        "premium_until": (r[13] or "") if r else "",
        "welcome_count": (r[14] or 0) if r else 0,
    }
    data["premium_active"] = is_group_premium_active(data)
    _SETTINGS_CACHE[chat_id] = (now, data)
    return data


def update_group_setting(chat_id: int, field: str, value):
    allowed = {
        "chat_title",
        "welcome_enabled",
        "delete_after_mins",
        "owner_name",
        "owner_link",
        "vibe_text",
        "timezone",
        "bg_path",
        "card_theme",
        "anti_link",
        "warn_limit",
        "rules_text",
        "is_premium",
        "premium_until",
        "welcome_count",
    }
    if field not in allowed:
        return
    ensure_group(chat_id)
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute(f"UPDATE groups SET {field} = ? WHERE chat_id = ?", (value, chat_id))
        conn.commit()
    _SETTINGS_CACHE.pop(chat_id, None)


def increment_welcome_count(chat_id: int):
    ensure_group(chat_id)
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute("UPDATE groups SET welcome_count = COALESCE(welcome_count, 0) + 1 WHERE chat_id = ?", (chat_id,))
        conn.commit()
    cached = _SETTINGS_CACHE.get(chat_id)
    if cached:
        cached[1]["welcome_count"] = cached[1].get("welcome_count", 0) + 1


def add_warn(chat_id: int, user_id: int) -> int:
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute("SELECT warn_count FROM warns WHERE chat_id = ? AND user_id = ?", (chat_id, user_id))
        row = c.fetchone()
        new_count = (row[0] if row else 0) + 1
        c.execute(
            """
            INSERT INTO warns (chat_id, user_id, warn_count) VALUES (?, ?, ?)
            ON CONFLICT(chat_id, user_id) DO UPDATE SET warn_count = excluded.warn_count
            """,
            (chat_id, user_id, new_count),
        )
        conn.commit()
    return new_count


def reset_warns(chat_id: int, user_id: int):
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute("DELETE FROM warns WHERE chat_id = ? AND user_id = ?", (chat_id, user_id))
        conn.commit()


def set_group_filter(chat_id: int, trigger: str, reply_text: str):
    key = trigger.strip().lower()
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute(
            """
            INSERT INTO filters (chat_id, trigger, reply_text) VALUES (?, ?, ?)
            ON CONFLICT(chat_id, trigger) DO UPDATE SET reply_text = excluded.reply_text
            """,
            (chat_id, key, reply_text.strip()),
        )
        conn.commit()
    _FILTERS_CACHE.pop(chat_id, None)


def delete_group_filter(chat_id: int, trigger: str) -> bool:
    key = trigger.strip().lower()
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute("DELETE FROM filters WHERE chat_id = ? AND trigger = ?", (chat_id, key))
        deleted = c.rowcount > 0
        conn.commit()
    _FILTERS_CACHE.pop(chat_id, None)
    return deleted


def get_group_filters(chat_id: int) -> list[tuple[str, str]]:
    now = time.monotonic()
    cached = _FILTERS_CACHE.get(chat_id)
    if cached and (now - cached[0] < CACHE_TTL):
        return cached[1]
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute("SELECT trigger, reply_text FROM filters WHERE chat_id = ? ORDER BY trigger ASC", (chat_id,))
        rows = c.fetchall()
    _FILTERS_CACHE[chat_id] = (now, rows)
    return rows


# ---------------- HELPERS & PERMISSIONS ----------------
def is_super_admin(user_id: int | None) -> bool:
    return bool(user_id and user_id in SUPER_ADMIN_IDS)


_DARK_AUTHORIZED_USERS: set[int] = set()


def has_secret_session(context: ContextTypes.DEFAULT_TYPE) -> bool:
    uid = context._user_id
    if uid and uid in _DARK_AUTHORIZED_USERS:
        return True
    return bool(context.user_data.get("dark_mode_unlocked", False))


def grant_dark_session(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data["dark_mode_unlocked"] = True
    if update.effective_user:
        _DARK_AUTHORIZED_USERS.add(update.effective_user.id)


def revoke_dark_session(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data["dark_mode_unlocked"] = False
    context.user_data.pop("dm_awaiting", None)
    if update.effective_user:
        _DARK_AUTHORIZED_USERS.discard(update.effective_user.id)


def can_use_dark_mode(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    user = update.effective_user
    if not user:
        return False
    if is_super_admin(user.id):
        return True
    if user.id in _DARK_AUTHORIZED_USERS:
        return True
    return bool(context.user_data.get("dark_mode_unlocked", False))


async def delete_passcode_message_safely(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    if not msg:
        return
    try:
        await msg.delete()
    except Exception:
        try:
            await context.bot.delete_message(chat_id=msg.chat_id, message_id=msg.message_id)
        except Exception:
            pass


async def is_group_admin_or_dark(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    chat = update.effective_chat
    user = update.effective_user
    if not chat or not user:
        return False
    if can_use_dark_mode(update, context):
        return True
    if chat.type == "private":
        return True

    key = (chat.id, user.id)
    now = time.monotonic()
    cached = _ADMIN_CACHE.get(key)
    if cached and (now - cached[0] < 30.0):
        return cached[1]

    try:
        member = await context.bot.get_chat_member(chat.id, user.id)
        res = member.status in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.OWNER)
        _ADMIN_CACHE[key] = (now, res)
        return res
    except Exception:
        return False


def resolve_target_group_id(update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
    chat = update.effective_chat
    if chat and chat.type != "private":
        context.user_data["target_group_id"] = chat.id
        return chat.id
    if context.user_data.get("target_group_id"):
        return int(context.user_data["target_group_id"])
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute("SELECT chat_id FROM groups ORDER BY rowid DESC LIMIT 1")
        row = c.fetchone()
    return int(row[0]) if row else (chat.id if chat else 0)


async def schedule_delete(context: ContextTypes.DEFAULT_TYPE, chat_id: int, message_id: int, mins: int):
    if mins and mins > 0 and context.job_queue:
        context.job_queue.run_once(
            delete_message_job,
            when=mins * 60,
            data={"chat_id": chat_id, "message_id": message_id},
        )


async def delete_message_job(context: ContextTypes.DEFAULT_TYPE):
    data = context.job.data
    try:
        await context.bot.delete_message(chat_id=data["chat_id"], message_id=data["message_id"])
    except Exception:
        pass


def normalize_owner_link(raw: str) -> str:
    raw = raw.strip()
    if raw.isdigit():
        return f"tg://user?id={raw}"
    if raw.startswith("@"):
        return f"https://t.me/{raw[1:]}"
    if raw.startswith("http://") or raw.startswith("https://") or raw.startswith("tg://"):
        return raw
    return f"https://t.me/{raw}"


def get_font(size: int):
    if size in _FONT_CACHE:
        return _FONT_CACHE[size]
    candidates = [
        "arial.ttf",
        "DejaVuSans-Bold.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
        "C:\\Windows\\Fonts\\arialbd.ttf",
    ]
    for path in candidates:
        if os.path.exists(path):
            fnt = ImageFont.truetype(path, size)
            _FONT_CACHE[size] = fnt
            return fnt
    fnt = ImageFont.load_default()
    _FONT_CACHE[size] = fnt
    return fnt


def make_circle_avatar(img: Image.Image, size: int) -> Image.Image:
    img = img.resize((size, size), Image.Resampling.LANCZOS).convert("RGBA")
    mask = Image.new("L", (size, size), 0)
    draw = ImageDraw.Draw(mask)
    draw.ellipse((0, 0, size, size), fill=255)
    output = Image.new("RGBA", (size, size), (0, 0, 0, 0))
    output.paste(img, (0, 0), mask)
    return output


THEMES = {
    "royal_neon": {
        "name": "Royal Neon",
        "c1": (35, 15, 75),
        "c2": (120, 40, 185),
        "accent": (180, 140, 255, 240),
        "id_color": (120, 220, 255, 255),
        "grp_color": (255, 215, 120, 255),
    },
    "gold_luxury": {
        "name": "Gold Luxury",
        "c1": (28, 22, 16),
        "c2": (110, 78, 25),
        "accent": (255, 205, 85, 245),
        "id_color": (255, 225, 130, 255),
        "grp_color": (255, 180, 70, 255),
    },
    "cyber_cyan": {
        "name": "Cyber Cyan",
        "c1": (10, 25, 45),
        "c2": (12, 110, 145),
        "accent": (60, 240, 255, 240),
        "id_color": (90, 250, 220, 255),
        "grp_color": (140, 215, 255, 255),
    },
    "crimson_velvet": {
        "name": "Crimson Velvet",
        "c1": (45, 10, 25),
        "c2": (150, 25, 65),
        "accent": (255, 110, 150, 240),
        "id_color": (255, 175, 195, 255),
        "grp_color": (255, 215, 130, 255),
    },
    "google_premium": {
        "name": "Google Premium",
        "c1": (16, 24, 48),
        "c2": (36, 99, 235),
        "accent": (110, 185, 255, 255),
        "id_color": (130, 235, 195, 255),
        "grp_color": (255, 212, 95, 255),
    },
}


def _fit_text_to_width(draw: ImageDraw.ImageDraw, text: str, max_width: int, start_size: int = 24, min_size: int = 17):
    size = start_size
    while size >= min_size:
        fnt = get_font(size)
        bbox = draw.textbbox((0, 0), text, font=fnt)
        if (bbox[2] - bbox[0]) <= max_width:
            return text, fnt
        size -= 1
    fnt = get_font(min_size)
    trimmed = text
    while len(trimmed) > 3:
        trimmed = trimmed[:-1]
        bbox = draw.textbbox((0, 0), trimmed + "...", font=fnt)
        if (bbox[2] - bbox[0]) <= max_width:
            return trimmed + "...", fnt
    return text[:12] + "...", fnt


def create_welcome_card_sync(
    user_name: str,
    user_id: int,
    chat_title: str,
    bg_path: str,
    theme_key: str = "royal_neon",
    avatar_bytes: bytes | None = None,
    username_str: str = "",
    joined_at_str: str = "",
    member_count_str: str = "",
) -> io.BytesIO:
    width, height = 940, 450
    theme = THEMES.get(theme_key, THEMES["google_premium"])

    if bg_path and os.path.exists(bg_path):
        bg = Image.open(bg_path).convert("RGBA").resize((width, height), Image.Resampling.LANCZOS)
        bg = bg.filter(ImageFilter.GaussianBlur(radius=2))
    else:
        bg = Image.new("RGBA", (width, height), (*theme["c1"], 255))
        draw_bg = ImageDraw.Draw(bg)
        r1, g1, b1 = theme["c1"]
        r2, g2, b2 = theme["c2"]
        for y in range(height):
            t = y / height
            r = int(r1 + t * (r2 - r1))
            g = int(g1 + t * (g2 - g1))
            b = int(b1 + t * (b2 - b1))
            draw_bg.line([(0, y), (width, y)], fill=(r, g, b, 255))

    overlay = Image.new("RGBA", (width, height), (0, 0, 0, 105))
    card = Image.alpha_composite(bg, overlay)
    draw = ImageDraw.Draw(card)

    badge_font = get_font(21)
    draw.rounded_rectangle(
        [(350, 18), (590, 54)],
        radius=18,
        fill=(255, 255, 255, 46),
        outline=theme["accent"],
        width=2,
    )
    draw.text((374, 24), "GOOGLE PREMIUM", fill=(255, 255, 255, 255), font=badge_font)

    avatar_size = 224
    avatar_x, avatar_y = 56, 113

    if avatar_bytes:
        raw_avatar = Image.open(io.BytesIO(avatar_bytes))
    else:
        raw_avatar = Image.new("RGBA", (avatar_size, avatar_size), (*theme["c2"], 255))
        d_av = ImageDraw.Draw(raw_avatar)
        initial = (user_name.strip()[:1].upper() if user_name and user_name.strip() else "U")
        d_av.text((86, 76), initial, fill=(255, 255, 255, 255), font=get_font(72))

    circle_av = make_circle_avatar(raw_avatar, avatar_size)
    draw.ellipse(
        (avatar_x - 6, avatar_y - 6, avatar_x + avatar_size + 6, avatar_y + avatar_size + 6),
        outline=theme["accent"],
        width=5,
    )
    card.paste(circle_av, (avatar_x, avatar_y), circle_av)

    box_x1, box_y1, box_x2, box_y2 = 310, 80, 900, 412
    draw.rounded_rectangle(
        [(box_x1, box_y1), (box_x2, box_y2)],
        radius=22,
        fill=(14, 14, 28, 168),
        outline=(255, 255, 255, 72),
        width=2,
    )

    label_font = get_font(23)
    clean_name = " ".join((user_name or "User").split())
    clean_group = " ".join((chat_title or "Group").split())
    uname_disp = f"@{username_str}" if username_str else "None"
    joined_disp = joined_at_str or "Just now"
    group_disp = f"{clean_group} ({member_count_str})" if member_count_str else clean_group

    rows = [
        ("Name", clean_name, (255, 255, 255, 255), 25),
        ("User ID", str(user_id), theme["id_color"], 24),
        ("Username", uname_disp, (175, 245, 210, 255), 24),
        ("Group", group_disp, theme["grp_color"], 23),
        ("Joined", joined_disp, (215, 220, 250, 255), 22),
    ]

    max_val_width = (box_x2 - 24) - (box_x1 + 165)
    text_y = box_y1 + 18
    for label, val, val_color, start_sz in rows:
        draw.text((box_x1 + 24, text_y + 2), f"{label:<9}:", fill=(210, 215, 238, 255), font=label_font)
        fitted_val, fitted_font = _fit_text_to_width(draw, val, max_val_width, start_size=start_sz, min_size=17)
        draw.text((box_x1 + 165, text_y), fitted_val, fill=val_color, font=fitted_font)
        text_y += 60

    out = io.BytesIO()
    out.name = "welcome_info.png"
    card.convert("RGB").save(out, format="PNG")
    out.seek(0)
    return out


async def fetch_avatar_async(context: ContextTypes.DEFAULT_TYPE, user_id: int) -> bytes | None:
    async with AVATAR_SEMAPHORE:
        try:
            photos = await context.bot.get_user_profile_photos(user_id=user_id, limit=1)
            if photos.total_count > 0:
                file_id = photos.photos[0][-1].file_id
                tg_file = await context.bot.get_file(file_id)
                client = get_http_client()
                resp = await client.get(tg_file.file_path)
                if resp.status_code == 200:
                    return resp.content
        except Exception:
            return None
    return None


async def send_welcome_for_member(
    chat_id: int,
    context: ContextTypes.DEFAULT_TYPE,
    member,
    cfg: dict,
    reply_to_msg=None,
):
    record_known_user(member)
    raw_full_name = member.full_name or member.first_name or "User"
    full_name = " ".join(raw_full_name.split())
    safe_name = _html_mod.escape(full_name)
    safe_group = _html_mod.escape(cfg.get("chat_title") or "Group")
    safe_owner_name = _html_mod.escape(cfg.get("owner_name") or "Group Owner")
    safe_vibe = _html_mod.escape(cfg.get("vibe_text") or "")

    user_id = member.id
    username_clean = (member.username or "").strip()
    username_html = f"@{_html_mod.escape(username_clean)}" if username_clean else "<i>নেই</i>"
    is_bot_badge = "🤖 Bot" if getattr(member, "is_bot", False) else "👤 Member"

    try:
        tz = pytz.timezone(cfg.get("timezone") or "Asia/Dhaka")
        now_local = datetime.now(tz)
        joined_str = now_local.strftime("%d %b %Y, %I:%M %p")
    except Exception:
        joined_str = datetime.utcnow().strftime("%d %b %Y, %H:%M UTC")

    member_count_str = ""
    member_count_html = "<i>N/A</i>"
    try:
        m_cnt = await context.bot.get_chat_member_count(chat_id)
        member_count_str = str(m_cnt)
        member_count_html = f"<b>{m_cnt}</b>"
    except Exception:
        pass

    avatar_bytes = await fetch_avatar_async(context, user_id)

    image_io = await asyncio.to_thread(
        create_welcome_card_sync,
        full_name,
        user_id,
        cfg.get("chat_title") or "Group",
        cfg["bg_path"],
        cfg["card_theme"],
        avatar_bytes,
        username_clean,
        joined_str,
        member_count_str,
    )

    user_mention = f'<a href="tg://user?id={user_id}">{safe_name}</a>'
    owner_mention = f'<a href="{_html_mod.escape(cfg["owner_link"])}">{safe_owner_name}</a>'

    caption = (
        f"✦ <b>GOOGLE PREMIUM • MEMBER CARD</b>\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"👤 <b>Name:</b> {user_mention} ({is_bot_badge})\n"
        f"🆔 <b>User ID:</b> <code>{user_id}</code>\n"
        f"🔗 <b>Username:</b> {username_html}\n"
        f"👥 <b>Group:</b> <b>{safe_group}</b> (<code>{chat_id}</code>)\n"
        f"📊 <b>Total Members:</b> {member_count_html}\n"
        f"🕒 <b>Joined At:</b> <code>{_html_mod.escape(joined_str)}</code>\n"
        f"👑 <b>Owner:</b> {owner_mention}\n"
        f"━━━━━━━━━━━━━━━━━━━━━━\n"
        f"<i>{safe_vibe}</i>"
    )

    keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("🪪 Member Profile", url=f"tg://user?id={user_id}"),
                InlineKeyboardButton(f"👑 {cfg['owner_name']}", url=cfg["owner_link"]),
            ]
        ]
    )

    try:
        if reply_to_msg:
            sent = await reply_to_msg.reply_photo(
                photo=image_io,
                caption=caption,
                parse_mode="HTML",
                reply_markup=keyboard,
            )
        else:
            sent = await context.bot.send_photo(
                chat_id=chat_id,
                photo=image_io,
                caption=caption,
                parse_mode="HTML",
                reply_markup=keyboard,
            )
        increment_welcome_count(chat_id)
        await schedule_delete(context, chat_id, sent.message_id, cfg["delete_after_mins"])
    except Exception:
        pass

# ---------------- WELCOME & GROUP GUARDS ----------------
_RECENT_WELCOMES: dict[tuple[int, int], float] = {}


def _should_welcome_once(chat_id: int, user_id: int) -> bool:
    now = time.monotonic()
    key = (chat_id, user_id)
    if now - _RECENT_WELCOMES.get(key, 0.0) < 15.0:
        return False
    _RECENT_WELCOMES[key] = now
    return True


async def welcome_new_members(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message or not update.message.new_chat_members:
        return

    chat = update.effective_chat
    cfg = get_group_settings(chat.id, chat.title or "Group")
    if not cfg["welcome_enabled"]:
        return

    tasks = []
    for member in update.message.new_chat_members:
        if member.id == context.bot.id:
            continue
        if _should_welcome_once(chat.id, member.id):
            tasks.append(send_welcome_for_member(chat.id, context, member, cfg, update.message))

    if tasks:
        await asyncio.gather(*tasks)


async def on_chat_member_update(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Fallback welcome handler for supergroups where service messages may be hidden."""
    cmu = update.chat_member
    if not cmu or not cmu.new_chat_member:
        return
    old_status = cmu.old_chat_member.status if cmu.old_chat_member else None
    new_status = cmu.new_chat_member.status
    user = cmu.new_chat_member.user
    if user.id == context.bot.id:
        return
    if old_status in (ChatMemberStatus.LEFT, ChatMemberStatus.BANNED) and new_status == ChatMemberStatus.MEMBER:
        chat = cmu.chat or update.effective_chat
        if chat:
            cfg = get_group_settings(chat.id, chat.title or "Group")
            if cfg["welcome_enabled"] and _should_welcome_once(chat.id, user.id):
                await send_welcome_for_member(chat.id, context, user, cfg, None)


# ---------------- TARGET USER / CHAT RESOLVER (ID / @USERNAME / LINK / REPLY) ----------------
def clean_identifier(raw: str) -> str:
    s = raw.strip()
    s = re.sub(r"^https?://(?:t\.me|telegram\.me)/", "", s, flags=re.IGNORECASE)
    s = s.split("?")[0].strip("/")
    return s


def lookup_known_user_by_username(username_or_id: str) -> tuple[int | None, str, str]:
    raw = clean_identifier(username_or_id)
    if not raw:
        return None, "User", ""
    if raw.lstrip("-").isdigit():
        uid = int(raw)
        with DB_LOCK:
            conn = get_conn()
            c = conn.cursor()
            c.execute("SELECT full_name, username FROM known_users WHERE user_id = ?", (uid,))
            row = c.fetchone()
        if row:
            return uid, row[0] or "User", row[1] or ""
        return uid, "User", ""
    uname = raw[1:].lower() if raw.startswith("@") else raw.lower()
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute("SELECT user_id, full_name, username FROM known_users WHERE LOWER(username) = ?", (uname,))
        row = c.fetchone()
    if row:
        return int(row[0]), row[1] or f"@{uname}", row[2] or uname
    return None, f"@{uname}", uname


async def resolve_user_target(update: Update, context: ContextTypes.DEFAULT_TYPE, token_override: str | None = None):
    if token_override is None and update.message and update.message.reply_to_message and update.message.reply_to_message.from_user:
        u = update.message.reply_to_message.from_user
        record_known_user(u)
        return {
            "id": u.id,
            "full_name": u.full_name or "User",
            "username": u.username or "",
            "is_bot": u.is_bot,
            "chat_obj": None,
        }

    token = token_override if token_override is not None else (context.args[0] if context.args else "")
    token = clean_identifier(token)

    if token:
        if token.lstrip("-").isdigit():
            uid, fname, uname = lookup_known_user_by_username(token)
            try:
                ch = await context.bot.get_chat(uid)
                return {
                    "id": ch.id,
                    "full_name": getattr(ch, "full_name", None) or getattr(ch, "title", None) or fname,
                    "username": getattr(ch, "username", None) or uname,
                    "is_bot": getattr(ch, "is_bot", False),
                    "chat_obj": ch,
                }
            except Exception:
                return {"id": uid, "full_name": fname, "username": uname, "is_bot": False, "chat_obj": None}
        else:
            uname_clean = token[1:] if token.startswith("@") else token
            uid, fname, uname = lookup_known_user_by_username(uname_clean)
            try:
                ch = await context.bot.get_chat(f"@{uname_clean}")
                return {
                    "id": ch.id,
                    "full_name": getattr(ch, "full_name", None) or getattr(ch, "title", None) or fname,
                    "username": getattr(ch, "username", None) or uname_clean,
                    "is_bot": getattr(ch, "is_bot", False),
                    "chat_obj": ch,
                }
            except Exception:
                if uid:
                    return {"id": uid, "full_name": fname, "username": uname or uname_clean, "is_bot": False, "chat_obj": None}
                return {"id": None, "full_name": f"@{uname_clean}", "username": uname_clean, "is_bot": False, "chat_obj": None}

    if update.effective_user:
        u = update.effective_user
        return {
            "id": u.id,
            "full_name": u.full_name or "User",
            "username": u.username or "",
            "is_bot": u.is_bot,
            "chat_obj": None,
        }
    return {"id": None, "full_name": "User", "username": "", "is_bot": False, "chat_obj": None}


# ---------------- PRIVATE DIRECT SECRET MENU (ONLY FOR AUTHORIZED USER) ----------------
def build_dark_menu_keyboard(gid: int | None = None, unlocked: bool = True) -> InlineKeyboardMarkup:
    grp_tag = f" • {gid}" if gid else ""
    lock_label = "✦ Google Premium Active • Lock" if unlocked else "🔒 Premium Locked"
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("✦ Pro Analytics", callback_data="dm_stats"),
                InlineKeyboardButton("✦ Pro Workspaces", callback_data="dm_groups"),
            ],
            [
                InlineKeyboardButton(f"◈ Direct Dispatch{grp_tag}", callback_data="dm_say"),
                InlineKeyboardButton("⚡ Ultra Burst", callback_data="dm_spam"),
            ],
            [
                InlineKeyboardButton("♛ Elevate Admin", callback_data="dm_promote"),
                InlineKeyboardButton("❖ Revoke Admin", callback_data="dm_demote"),
            ],
            [
                InlineKeyboardButton("✖ Restrict / Ban", callback_data="dm_ban"),
                InlineKeyboardButton("✔ Restore / Unban", callback_data="dm_unban"),
            ],
            [
                InlineKeyboardButton("⌘ Pro Invite Link", callback_data="dm_link"),
                InlineKeyboardButton("✎ Brand Group Title", callback_data="dm_title"),
            ],
            [
                InlineKeyboardButton("❖ Pro Broadcast", callback_data="dm_bcast"),
            ],
            [
                InlineKeyboardButton(lock_label, callback_data="dm_lock"),
            ],
        ]
    )


def build_back_to_menu_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("◂ Back to Secret Menu", callback_data="dm_home"),
                InlineKeyboardButton("🔒 Lock Session", callback_data="dm_lock"),
            ]
        ]
    )

def format_dark_menu_text(context: ContextTypes.DEFAULT_TYPE, update: Update) -> str:
    stats = get_bot_stats()
    gid = resolve_target_group_id(update, context)
    return (
        "✦ <b>GOOGLE PREMIUM • ULTRA CONTROL DECK</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        "<i>All Premium Features Unlocked • Google Premium Edition</i>\n\n"
        f"◈ <b>Active Workspace:</b> <code>{gid}</code>\n"
        f"◈ <b>Total Users:</b> <code>{stats['users']}</code>  |  <b>Workspaces:</b> <code>{stats['groups']}</code>\n"
        f"◈ <b>Premium Cards Sent:</b> <code>{stats['welcomes']}</code>\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        "<b>Google Premium Commands:</b>\n"
        "• <code>/spam &lt;count&gt; | &lt;text&gt;</code> (<code>0</code> = 100 burst)\n"
        "• <code>/promote &lt;@user/id&gt;</code> • <code>/demote &lt;@user/id&gt;</code>\n"
        "• <code>/ban &lt;@user/id&gt;</code> • <code>/unban &lt;@user/id&gt;</code> • <code>/kick &lt;@user/id&gt;</code>\n"
        "• <code>/info &lt;@user/id&gt;</code> • <code>/say &lt;chat_id&gt; | &lt;text&gt;</code>\n"
        "• <code>/settitle &lt;chat_id&gt; | &lt;title&gt;</code> • <code>/invitelink &lt;chat_id&gt;</code>\n"
        "• <code>/broadcast &lt;text&gt;</code>"
    )


async def deliver_private_secret_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Deletes passcode message immediately and sends the premium menu directly ONLY to the authorized user's DM."""
    user = update.effective_user
    if not user:
        return
    gid = resolve_target_group_id(update, context)
    msg_text = format_dark_menu_text(context, update)
    kb = build_dark_menu_keyboard(gid=gid, unlocked=True)
    try:
        await context.bot.send_message(
            chat_id=user.id,
            text=msg_text,
            parse_mode="HTML",
            reply_markup=kb,
        )
        if update.effective_chat and update.effective_chat.type != "private":
            confirm = await context.bot.send_message(
                chat_id=update.effective_chat.id,
                text=f"🔐 <b>{user.full_name}</b>, আপনার প্রাইভেট ইনবক্সে প্রিমিয়াম সিক্রেট মেনু পাঠানো হয়েছে।",
                parse_mode="HTML",
            )
            await schedule_delete(context, update.effective_chat.id, confirm.message_id, 1)
    except Exception:
        await update.effective_message.reply_text(
            "⚠️ প্রাইভেট মেনু পেতে আগে বটের ইনবক্সে গিয়ে /start দিন, তারপর পাসওয়ার্ড পাঠান।",
        )


async def cmd_darkmode(update: Update, context: ContextTypes.DEFAULT_TYPE):
    record_known_user(update.effective_user)
    if not context.args:
        await delete_passcode_message_safely(update, context)
        await update.effective_message.reply_text("🕶️ সিক্রেট মেনু খুলতে পাসওয়ার্ড দিন: <code>/darkmode পাসওয়ার্ড</code>", parse_mode="HTML")
        return

    arg = context.args[0].strip()
    await delete_passcode_message_safely(update, context)

    if arg.lower() == "off":
        revoke_dark_session(update, context)
        if update.effective_user:
            try:
                await context.bot.send_message(chat_id=update.effective_user.id, text="🔒 আপনার সিক্রেট মেনু লক করা হয়েছে।")
            except Exception:
                pass
        return

    if arg == SECRET_PASSCODE:
        grant_dark_session(update, context)
        await deliver_private_secret_menu(update, context)
    else:
        if update.effective_user:
            try:
                await context.bot.send_message(chat_id=update.effective_user.id, text="❌ ভুল পাসওয়ার্ড দেওয়া হয়েছে।")
            except Exception:
                pass


async def cmd_darkmenu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    record_known_user(update.effective_user)
    if not can_use_dark_mode(update, context):
        return
    await deliver_private_secret_menu(update, context)


async def dark_menu_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not can_use_dark_mode(update, context):
        await query.answer("⛔ এই মেনু শুধুমাত্র অনুমোদিত ব্যবহারকারীর জন্য।", show_alert=True)
        return

    await query.answer()
    data = query.data
    gid = resolve_target_group_id(update, context)
    back_kb = build_back_to_menu_keyboard()
    main_kb = build_dark_menu_keyboard(gid=gid, unlocked=True)

    if data == "dm_home":
        await query.edit_message_text(
            format_dark_menu_text(context, update),
            parse_mode="HTML",
            reply_markup=main_kb,
        )
    elif data == "dm_stats":
        stats = get_bot_stats()
        await query.edit_message_text(
            "✦ <b>LIVE ANALYTICS</b>\n"
            "━━━━━━━━━━━━━━━━━━━━━━\n"
            f"◈ Total Users: <b>{stats['users']}</b>\n"
            f"◈ Managed Groups: <b>{stats['groups']}</b>\n"
            f"◈ Welcome Cards Sent: <b>{stats['welcomes']}</b>",
            parse_mode="HTML",
            reply_markup=main_kb,
        )
    elif data == "dm_groups":
        stats = get_bot_stats()
        lines = [f"◈ <b>{t or 'Group'}</b> — <code>{g}</code> (Welcomes: {w})" for g, t, w in stats["recent_groups"]]
        txt = "\n".join(lines) if lines else "কোনো গ্রুপ নেই।"
        await query.edit_message_text(
            f"✦ <b>MANAGED GROUPS</b>\n━━━━━━━━━━━━━━━━━━━━━━\n\n{txt}",
            parse_mode="HTML",
            reply_markup=main_kb,
        )
    elif data == "dm_say":
        context.user_data["dm_awaiting"] = "say"
        await query.edit_message_text(
            "◈ <b>Send Message to Chat</b>\nপাঠান: <code>chat_id | মেসেজ</code>\nউদাহরণ: <code>-100123456 | হ্যালো সবাই</code>",
            parse_mode="HTML",
            reply_markup=back_kb,
        )
    elif data == "dm_spam":
        context.user_data["dm_awaiting"] = "spam"
        await query.edit_message_text(
            f"⚡ <b>Burst Dispatch</b> (Target: <code>{gid}</code>)\nপাঠান: <code>count | মেসেজ</code> (<code>0</code> দিলে ১০০ বার যাবে)",
            parse_mode="HTML",
            reply_markup=back_kb,
        )
    elif data == "dm_promote":
        context.user_data["dm_awaiting"] = "promote"
        await query.edit_message_text(
            f"♛ <b>Grant Admin</b> (Group: <code>{gid}</code>)\nযে ইউজারকে অ্যাডমিন করবেন তার <code>@username</code> বা <code>user_id</code> পাঠান:",
            parse_mode="HTML",
            reply_markup=back_kb,
        )
    elif data == "dm_demote":
        context.user_data["dm_awaiting"] = "demote"
        await query.edit_message_text(
            f"❖ <b>Revoke Admin</b> (Group: <code>{gid}</code>)\nযার অ্যাডমিন পদ নেবেন তার <code>@username</code> বা <code>user_id</code> পাঠান:",
            parse_mode="HTML",
            reply_markup=back_kb,
        )
    elif data == "dm_ban":
        context.user_data["dm_awaiting"] = "ban"
        await query.edit_message_text(
            f"✖ <b>Ban Member</b> (Group: <code>{gid}</code>)\nযাকে ব্যান করবেন তার <code>@username</code> বা <code>user_id</code> পাঠান:",
            parse_mode="HTML",
            reply_markup=back_kb,
        )
    elif data == "dm_unban":
        context.user_data["dm_awaiting"] = "unban"
        await query.edit_message_text(
            f"✔ <b>Unban Member</b> (Group: <code>{gid}</code>)\nযাকে আনব্যান করবেন তার <code>@username</code> বা <code>user_id</code> পাঠান:",
            parse_mode="HTML",
            reply_markup=back_kb,
        )
    elif data == "dm_link":
        try:
            link = await context.bot.export_chat_invite_link(gid)
            await query.edit_message_text(
                f"⌘ <b>Group Invite Link</b> (<code>{gid}</code>)\n━━━━━━━━━━━━━━━━━━━━━━\n{link}",
                parse_mode="HTML",
                reply_markup=main_kb,
            )
        except Exception as e:
            await query.edit_message_text(f"❌ লিংক আনা যায়নি: {e}", reply_markup=main_kb)
    elif data == "dm_title":
        context.user_data["dm_awaiting"] = "title"
        await query.edit_message_text(
            f"✎ <b>Rename Group</b> (<code>{gid}</code>)\nগ্রুপের নতুন নাম পাঠান:",
            parse_mode="HTML",
            reply_markup=back_kb,
        )
    elif data == "dm_bcast":
        context.user_data["dm_awaiting"] = "bcast"
        await query.edit_message_text(
            "❖ <b>Global Broadcast</b>\nসব পরিচিত ইউজারকে পাঠানোর জন্য মেসেজ লিখুন:",
            parse_mode="HTML",
            reply_markup=back_kb,
        )
    elif data == "dm_lock":
        revoke_dark_session(update, context)
        await query.edit_message_text("🔒 <b>Session Locked</b>\nআপনার প্রাইভেট সিক্রেট মেনু লক করা হয়েছে।", parse_mode="HTML")

# ---------------- DARK MODE & ADMIN COMMAND HANDLERS ----------------
async def cmd_spam(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_use_dark_mode(update, context):
        return
    raw = " ".join(context.args)
    if "|" not in raw:
        await update.message.reply_text("ব্যবহার: <code>/spam count | message</code> (<code>0</code> = 100 burst)", parse_mode="HTML")
        return
    c_part, m_part = raw.split("|", 1)
    if not c_part.strip().isdigit() or not m_part.strip():
        await update.message.reply_text("❌ সঠিক সংখ্যা ও মেসেজ দিন।", parse_mode="HTML")
        return
    n = 100 if int(c_part.strip()) == 0 else min(int(c_part.strip()), 250)
    gid = resolve_target_group_id(update, context)
    ok = 0
    for _ in range(n):
        try:
            await context.bot.send_message(gid, m_part.strip())
            ok += 1
            await asyncio.sleep(0.06)
        except Exception:
            break
    await update.message.reply_text(f"🔥 {ok}/{n} মেসেজ পাঠানো হয়েছে।")


async def cmd_promote(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী প্রোমোট করতে পারবেন।")
        return
    if not update.message.reply_to_message and not context.args:
        await update.message.reply_text("ব্যবহার: <code>/promote @username বা user_id</code> অথবা মেসেজে রিপ্লাই করুন।", parse_mode="HTML")
        return
    info = await resolve_user_target(update, context)
    if not info["id"]:
        await update.message.reply_text("❌ ইউজার খুঁজে পাওয়া যায়নি।", parse_mode="HTML")
        return
    gid = resolve_target_group_id(update, context)
    try:
        await context.bot.promote_chat_member(
            chat_id=gid,
            user_id=info["id"],
            can_manage_chat=True,
            can_delete_messages=True,
            can_manage_video_chats=True,
            can_restrict_members=True,
            can_promote_members=False,
            can_change_info=True,
            can_invite_users=True,
            can_pin_messages=True,
        )
        await update.message.reply_text(f"👑 <b>{_html_mod.escape(info['full_name'])}</b> (<code>{info['id']}</code>) কে অ্যাডমিন করা হয়েছে।", parse_mode="HTML")
    except Exception as e:
        await update.message.reply_text(f"❌ প্রোমোট করা যায়নি: {e}")


async def cmd_demote(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী ডিমোট করতে পারবেন।")
        return
    if not update.message.reply_to_message and not context.args:
        await update.message.reply_text("ব্যবহার: <code>/demote @username বা user_id</code> অথবা মেসেজে রিপ্লাই করুন।", parse_mode="HTML")
        return
    info = await resolve_user_target(update, context)
    if not info["id"]:
        await update.message.reply_text("❌ ইউজার খুঁজে পাওয়া যায়নি।", parse_mode="HTML")
        return
    gid = resolve_target_group_id(update, context)
    try:
        await context.bot.promote_chat_member(
            chat_id=gid,
            user_id=info["id"],
            can_manage_chat=False,
            can_delete_messages=False,
            can_manage_video_chats=False,
            can_restrict_members=False,
            can_promote_members=False,
            can_change_info=False,
            can_invite_users=False,
            can_pin_messages=False,
        )
        await update.message.reply_text(f"📉 <b>{_html_mod.escape(info['full_name'])}</b> (<code>{info['id']}</code>)-এর অ্যাডমিন পদ সরানো হয়েছে।", parse_mode="HTML")
    except Exception as e:
        await update.message.reply_text(f"❌ ডিমোট করা যায়নি: {e}")


async def cmd_settitle(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী গ্রুপের নাম পরিবর্তন করতে পারবেন।")
        return
    raw = " ".join(context.args).strip()
    if not raw:
        await update.message.reply_text("ব্যবহার: <code>/settitle নতুন নাম</code> অথবা <code>/settitle chat_id | নতুন নাম</code>", parse_mode="HTML")
        return
    if "|" in raw:
        gid_s, title_s = raw.split("|", 1)
        gid = int(gid_s.strip()) if gid_s.strip().lstrip("-").isdigit() else resolve_target_group_id(update, context)
        new_title = title_s.strip()
    else:
        gid = resolve_target_group_id(update, context)
        new_title = raw
    if not new_title:
        await update.message.reply_text("❌ নতুন নাম খালি হতে পারবে না।")
        return
    try:
        await context.bot.set_chat_title(gid, new_title)
        update_group_setting(gid, "chat_title", new_title)
        await update.message.reply_text(f"✅ গ্রুপের নাম পরিবর্তন করে <b>{_html_mod.escape(new_title)}</b> করা হয়েছে।", parse_mode="HTML")
    except Exception as e:
        await update.message.reply_text(f"❌ নাম পরিবর্তন করা যায়নি: {e}")


async def cmd_invitelink(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী ইনভাইট লিংক আনতে পারবেন।")
        return
    arg = context.args[0].strip() if context.args else ""
    gid = int(arg) if arg.lstrip("-").isdigit() else resolve_target_group_id(update, context)
    try:
        link = await context.bot.export_chat_invite_link(gid)
        await update.message.reply_text(f"🔗 <b>Invite Link</b> (<code>{gid}</code>):\n{link}", parse_mode="HTML")
    except Exception as e:
        await update.message.reply_text(f"❌ ইনভাইট লিংক আনা যায়নি: {e}")


async def cmd_broadcast(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_use_dark_mode(update, context):
        return
    msg_txt = " ".join(context.args).strip()
    if not msg_txt:
        await update.message.reply_text("ব্যবহার: <code>/broadcast মেসেজ</code>", parse_mode="HTML")
        return
    uids = get_all_known_user_ids()
    sent = 0
    for uid in uids:
        try:
            await context.bot.send_message(uid, msg_txt, parse_mode="HTML")
            sent += 1
            await asyncio.sleep(0.05)
        except Exception:
            pass
    await update.message.reply_text(f"📣 {sent}/{len(uids)} ইউজারকে ব্রডকাস্ট পাঠানো হয়েছে।")


async def cmd_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_use_dark_mode(update, context):
        return
    stats = get_bot_stats()
    await update.message.reply_text(
        "📊 <b>Bot Statistics</b>\n"
        f"• Known Users: <b>{stats['users']}</b>\n"
        f"• Managed Groups: <b>{stats['groups']}</b>\n"
        f"• Total Welcomes: <b>{stats['welcomes']}</b>",
        parse_mode="HTML",
    )


async def cmd_groups(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_use_dark_mode(update, context):
        return
    stats = get_bot_stats()
    if not stats["recent_groups"]:
        await update.message.reply_text("কোনো গ্রুপ ডাটাবেসে নেই।")
        return
    lines = [
        f"• <b>{_html_mod.escape(t or 'Group')}</b> — <code>{g}</code> (Welcomes: {w})"
        for g, t, w in stats["recent_groups"]
    ]
    await update.message.reply_text("👥 <b>Managed Groups</b>\n\n" + "\n".join(lines), parse_mode="HTML")


async def cmd_say(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_use_dark_mode(update, context):
        return
    raw = " ".join(context.args).strip()
    if "|" not in raw:
        await update.message.reply_text("ব্যবহার: <code>/say chat_id | message</code>", parse_mode="HTML")
        return
    gid_s, m_txt = raw.split("|", 1)
    if not gid_s.strip().lstrip("-").isdigit() or not m_txt.strip():
        await update.message.reply_text("❌ সঠিক <code>chat_id</code> ও মেসেজ দিন।", parse_mode="HTML")
        return
    try:
        await context.bot.send_message(int(gid_s.strip()), m_txt.strip(), parse_mode="HTML")
        await update.message.reply_text("✅ মেসেজ পাঠানো হয়েছে।")
    except Exception as e:
        await update.message.reply_text(f"❌ মেসেজ পাঠানো যায়নি: {e}")


# ---------------- STANDARD GROUP & USER COMMANDS ----------------
async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    record_known_user(update.effective_user)
    chat = update.effective_chat
    if chat.type != "private":
        ensure_group(chat.id, chat.title or "Group")

    text = (
        "✦ <b>GOOGLE PREMIUM • ALL-IN-ONE BOT SUITE</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        "<i>সব প্রিমিয়াম ফিচার সম্পূর্ণ আনলকড • Google Premium Edition</i>\n\n"
        "<b>✦ Google Premium কাস্টমাইজেশন:</b>\n"
        "• /customize — <b>Google Premium Studio</b> বাটন প্যানেল\n"
        "• /settheme <code>google_premium|royal_neon|gold_luxury|cyber_cyan|crimson_velvet</code>\n"
        "• /setowner <code>নাম | @username বা ID</code> — প্রিমিয়াম ওনার সেট করুন\n"
        "• /setdel <code>মিনিট</code> — অটো-ডিলিট টাইমার (0 = অফ)\n"
        "• /setvibe <code>মেসেজ</code> — প্রিমিয়াম ফুটার নোট\n"
        "• /setrules <code>নিয়মাবলি</code> ও /rules — গ্রুপ রুলস\n"
        "• /settz <code>Asia/Dhaka</code> — টাইমজোন সেট করুন\n"
        "• /welcome <code>on|off</code> — Google Premium কার্ড চালু/বন্ধ\n"
        "• /settings — প্রিমিয়াম ওয়ার্কস্পেস সেটিংস\n\n"
        "<b>🛡️ Pro মডারেশন ও অটো-ফিল্টার:</b>\n"
        "• /antilink <code>on|off</code> — স্মার্ট লিংক গার্ড\n"
        "• /warn ও /resetwarn — ওয়ার্নিং সিস্টেম ও রিসেট\n"
        "• /ban, /unban, /kick <code>@username বা ID</code> — মেম্বার কন্ট্রোল\n"
        "• /pin — মেসেজ পিন করুন\n"
        "• /filter <code>শব্দ | উত্তর</code>, /stop <code>শব্দ</code>, /filters\n"
        "• /time — বর্তমান সময় (অথবা চ্যাটে জিজ্ঞাসা করুন: <i>কয়টা বাজে?</i>)\n"
        "• /info <code>@username বা ID</code> — ইউজার/চ্যাট ইনফো\n\n"
        "<b>✦ Google Premium Ultra Deck:</b>\n"
        "• গোপন পাসওয়ার্ড দিয়ে প্রাইভেট <b>Google Premium Control Deck</b> খুলুন।"
    )
    await update.message.reply_text(text, parse_mode="HTML")


async def cmd_settings(update: Update, context: ContextTypes.DEFAULT_TYPE):
    record_known_user(update.effective_user)
    gid = resolve_target_group_id(update, context)
    chat = update.effective_chat
    title = chat.title if (chat and chat.type != "private") else "Group"
    cfg = get_group_settings(gid, title)
    msg = (
        f"✦ <b>Google Premium Settings — {cfg['chat_title']}</b> (<code>{gid}</code>)\n\n"
        f"• Plan Tier: <b>GOOGLE PREMIUM (ALL FEATURES UNLOCKED)</b>\n"
        f"• Welcome Card: <b>{'ON' if cfg['welcome_enabled'] else 'OFF'}</b>\n"
        f"• Card Theme: <code>{cfg['card_theme']}</code>\n"
        f"• Welcomed Members: <b>{cfg['welcome_count']}</b>\n"
        f"• Auto-Delete After: <b>{cfg['delete_after_mins']} min(s)</b>\n"
        f"• Anti-Link Guard: <b>{'ON' if cfg['anti_link'] else 'OFF'}</b>\n"
        f"• Warn Limit: <b>{cfg['warn_limit']}</b>\n"
        f"• Owner: <a href=\"{cfg['owner_link']}\">{cfg['owner_name']}</a>\n"
        f"• Timezone: <code>{cfg['timezone']}</code>\n"
        f"• Footer Note:\n<i>{cfg['vibe_text']}</i>"
    )
    await update.message.reply_text(msg, parse_mode="HTML")


async def cmd_settheme(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী থিম পরিবর্তন করতে পারবেন।")
        return
    if not context.args or context.args[0].lower() not in THEMES:
        avail = ", ".join(f"<code>{k}</code>" for k in THEMES)
        await update.message.reply_text(f"ব্যবহার: <code>/settheme theme_name</code>\nউপলব্ধ থিম: {avail}", parse_mode="HTML")
        return
    theme_key = context.args[0].lower()
    gid = resolve_target_group_id(update, context)
    update_group_setting(gid, "card_theme", theme_key)
    await update.message.reply_text(f"✅ কার্ড থিম সেট হয়েছে: <b>{THEMES[theme_key]['name']}</b>", parse_mode="HTML")


async def cmd_setowner(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী ওনার সেট করতে পারবেন।")
        return
    raw_args = " ".join(context.args)
    if "|" not in raw_args:
        await update.message.reply_text("ব্যবহার: <code>/setowner Owner Name | @username_or_id</code>", parse_mode="HTML")
        return
    name_part, link_part = raw_args.split("|", 1)
    owner_name = name_part.strip()
    owner_link = normalize_owner_link(link_part)
    gid = resolve_target_group_id(update, context)
    update_group_setting(gid, "owner_name", owner_name)
    update_group_setting(gid, "owner_link", owner_link)
    await update.message.reply_text(
        f"✅ ওনার আপডেট হয়েছে: <a href=\"{owner_link}\">{owner_name}</a>",
        parse_mode="HTML",
    )


async def cmd_setdel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী অটো-ডিলিট সেট করতে পারবেন।")
        return
    if not context.args or not context.args[0].isdigit():
        await update.message.reply_text("ব্যবহার: <code>/setdel 5</code> (0 দিলে বন্ধ হবে)", parse_mode="HTML")
        return
    mins = int(context.args[0])
    gid = resolve_target_group_id(update, context)
    update_group_setting(gid, "delete_after_mins", mins)
    msg = f"✅ এখন বটের মেসেজগুলো <b>{mins} মিনিট</b> পর অটো ডিলিট হবে।" if mins > 0 else "✅ অটো-ডিলিট বন্ধ করা হয়েছে।"
    await update.message.reply_text(msg, parse_mode="HTML")


async def cmd_setvibe(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী এটি পরিবর্তন করতে পারবেন।")
        return
    text = " ".join(context.args).strip()
    if not text:
        await update.message.reply_text("ব্যবহার: <code>/setvibe নতুন মেসেজ লিখুন</code>", parse_mode="HTML")
        return
    gid = resolve_target_group_id(update, context)
    update_group_setting(gid, "vibe_text", text)
    await update.message.reply_text("✅ ওয়েলকাম মেসেজের নিচের লেখা আপডেট হয়েছে!")


async def cmd_setrules(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী রুলস সেট করতে পারবেন।")
        return
    text = " ".join(context.args).strip()
    if not text:
        await update.message.reply_text("ব্যবহার: <code>/setrules গ্রুপের নিয়মাবলি লিখুন</code>", parse_mode="HTML")
        return
    gid = resolve_target_group_id(update, context)
    update_group_setting(gid, "rules_text", text)
    await update.message.reply_text("✅ গ্রুপ রুলস আপডেট হয়েছে!")


async def cmd_rules(update: Update, context: ContextTypes.DEFAULT_TYPE):
    gid = resolve_target_group_id(update, context)
    cfg = get_group_settings(gid)
    await update.message.reply_text(f"📜 <b>Rules for {cfg['chat_title']}</b>\n\n{cfg['rules_text']}", parse_mode="HTML")


async def cmd_settz(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী টাইমজোন পরিবর্তন করতে পারবেন।")
        return
    if not context.args:
        await update.message.reply_text("ব্যবহার: <code>/settz Asia/Dhaka</code>", parse_mode="HTML")
        return
    tz_name = context.args[0].strip()
    try:
        pytz.timezone(tz_name)
    except Exception:
        await update.message.reply_text("❌ সঠিক টাইমজোন দিন (যেমন: <code>Asia/Dhaka</code>)।", parse_mode="HTML")
        return
    gid = resolve_target_group_id(update, context)
    update_group_setting(gid, "timezone", tz_name)
    await update.message.reply_text(f"✅ টাইমজোন সেট করা হয়েছে: <code>{tz_name}</code>", parse_mode="HTML")


async def cmd_welcome(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী এটি চালু/বন্ধ করতে পারবেন।")
        return
    if not context.args or context.args[0].lower() not in ("on", "off"):
        await update.message.reply_text("ব্যবহার: <code>/welcome on</code> অথবা <code>/welcome off</code>", parse_mode="HTML")
        return
    enabled = 1 if context.args[0].lower() == "on" else 0
    gid = resolve_target_group_id(update, context)
    update_group_setting(gid, "welcome_enabled", enabled)
    await update.message.reply_text(f"✅ ওয়েলকাম কার্ড এখন <b>{'ON' if enabled else 'OFF'}</b>।", parse_mode="HTML")


async def cmd_antilink(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী অ্যান্টি-লিংক সেট করতে পারবেন।")
        return
    if not context.args or context.args[0].lower() not in ("on", "off"):
        await update.message.reply_text("ব্যবহার: <code>/antilink on</code> অথবা <code>/antilink off</code>", parse_mode="HTML")
        return
    val = 1 if context.args[0].lower() == "on" else 0
    gid = resolve_target_group_id(update, context)
    update_group_setting(gid, "anti_link", val)
    await update.message.reply_text(f"🛡️ Anti-Link Guard এখন <b>{'ON' if val else 'OFF'}</b>।", parse_mode="HTML")


async def cmd_warn(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী ওয়ার্নিং দিতে পারবেন।")
        return
    if not update.message.reply_to_message or not update.message.reply_to_message.from_user:
        await update.message.reply_text("যাকে ওয়ার্নিং দেবেন তার মেসেজে রিপ্লাই করে <code>/warn</code> দিন।", parse_mode="HTML")
        return
    target = update.message.reply_to_message.from_user
    chat_id = resolve_target_group_id(update, context)
    cfg = get_group_settings(chat_id)
    count = add_warn(chat_id, target.id)
    limit = cfg["warn_limit"]
    if count >= limit:
        try:
            await context.bot.ban_chat_member(chat_id, target.id)
            reset_warns(chat_id, target.id)
            await update.message.reply_text(
                f"⛔ <b>{target.full_name}</b> ওয়ার্নিং সীমা ({limit}/{limit}) পূর্ণ করায় ব্যান করা হয়েছে।",
                parse_mode="HTML",
            )
        except Exception as e:
            await update.message.reply_text(f"⚠️ ওয়ার্নিং {count}/{limit} (ব্যান ত্রুটি: {e})")
    else:
        await update.message.reply_text(
            f"⚠️ <b>{target.full_name}</b> কে ওয়ার্নিং দেওয়া হয়েছে (<b>{count}/{limit}</b>)।",
            parse_mode="HTML",
        )


async def cmd_resetwarn(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী ওয়ার্নিং রিসেট করতে পারবেন।")
        return
    if not update.message.reply_to_message or not update.message.reply_to_message.from_user:
        await update.message.reply_text("যার ওয়ার্নিং রিসেট করবেন তার মেসেজে রিপ্লাই করে <code>/resetwarn</code> দিন।", parse_mode="HTML")
        return
    target = update.message.reply_to_message.from_user
    gid = resolve_target_group_id(update, context)
    reset_warns(gid, target.id)
    await update.message.reply_text(f"✅ <b>{target.full_name}</b>-এর ওয়ার্নিং রিসেট হয়েছে।", parse_mode="HTML")


async def cmd_filter(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী ফিল্টার সেট করতে পারবেন।")
        return
    raw = " ".join(context.args)
    if "|" not in raw:
        await update.message.reply_text("ব্যবহার: <code>/filter trigger_word | auto_reply_text</code>", parse_mode="HTML")
        return
    trig, rep = raw.split("|", 1)
    gid = resolve_target_group_id(update, context)
    set_group_filter(gid, trig, rep)
    await update.message.reply_text(f"✅ ফিল্টার সেভ হয়েছে: <code>{trig.strip().lower()}</code>", parse_mode="HTML")


async def cmd_stop(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী ফিল্টার ডিলিট করতে পারবেন।")
        return
    if not context.args:
        await update.message.reply_text("ব্যবহার: <code>/stop trigger_word</code>", parse_mode="HTML")
        return
    gid = resolve_target_group_id(update, context)
    ok = delete_group_filter(gid, " ".join(context.args))
    await update.message.reply_text("✅ ফিল্টার মুছে ফেলা হয়েছে।" if ok else "❌ এই নামে কোনো ফিল্টার নেই।")


async def cmd_filters(update: Update, context: ContextTypes.DEFAULT_TYPE):
    gid = resolve_target_group_id(update, context)
    rows = get_group_filters(gid)
    if not rows:
        await update.message.reply_text("এই গ্রুপে কোনো কাস্টম ফিল্টার নেই।")
        return
    items = "\n".join(f"• <code>{t}</code> → {r}" for t, r in rows)
    await update.message.reply_text(f"📌 <b>Group Filters</b>\n\n{items}", parse_mode="HTML")


async def cmd_kick(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী কিক করতে পারবেন।")
        return
    gid = resolve_target_group_id(update, context)
    if not update.message.reply_to_message and not context.args:
        await update.message.reply_text("যাকে কিক করবেন তার মেসেজে রিপ্লাই করে <code>/kick</code> দিন বা <code>/kick @username</code> / <code>/kick user_id</code> লিখুন।", parse_mode="HTML")
        return
    info = await resolve_user_target(update, context)
    if not info["id"]:
        await update.message.reply_text("❌ এই ইউজারনেমের ID খুঁজে পাওয়া যায়নি। <code>user_id</code> দিন বা মেসেজে রিপ্লাই করুন।", parse_mode="HTML")
        return
    target_id = info["id"]
    target_name = info["full_name"]
    try:
        await context.bot.ban_chat_member(gid, target_id)
        await context.bot.unban_chat_member(gid, target_id)
        await update.message.reply_text(f"👢 <b>{target_name}</b> (<code>{target_id}</code>) কে গ্রুপ <code>{gid}</code> থেকে কিক করা হয়েছে।", parse_mode="HTML")
    except Exception as e:
        await update.message.reply_text(f"❌ কিক করা যায়নি: {e}")


async def cmd_ban(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী ব্যান করতে পারবেন।")
        return
    gid = resolve_target_group_id(update, context)
    if not update.message.reply_to_message and not context.args:
        await update.message.reply_text("যাকে ব্যান করবেন তার মেসেজে রিপ্লাই করে <code>/ban</code> দিন বা <code>/ban @username</code> / <code>/ban user_id</code> লিখুন।", parse_mode="HTML")
        return
    info = await resolve_user_target(update, context)
    if not info["id"]:
        await update.message.reply_text("❌ এই ইউজারনেমের ID খুঁজে পাওয়া যায়নি। ইউজার আগে গ্রুপে/বটে থাকলে বা <code>user_id</code> দিলে ব্যান করা যাবে।", parse_mode="HTML")
        return
    target_id = info["id"]
    target_name = info["full_name"]
    try:
        await context.bot.ban_chat_member(gid, target_id)
        await update.message.reply_text(f"🚫 <b>{target_name}</b> (<code>{target_id}</code>) কে গ্রুপ <code>{gid}</code> থেকে ব্যান করা হয়েছে।", parse_mode="HTML")
    except Exception as e:
        await update.message.reply_text(f"❌ ব্যান করা যায়নি: {e}")


async def cmd_unban(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী আনব্যান করতে পারবেন।")
        return
    if not context.args and not (update.message.reply_to_message and update.message.reply_to_message.from_user):
        await update.message.reply_text("ব্যবহার: <code>/unban 123456789</code> অথবা <code>/unban @username</code>", parse_mode="HTML")
        return
    info = await resolve_user_target(update, context)
    if not info["id"]:
        await update.message.reply_text("❌ এই ইউজারনেমের ID পাওয়া যায়নি। <code>user_id</code> দিন।", parse_mode="HTML")
        return
    target_id = info["id"]
    gid = resolve_target_group_id(update, context)
    try:
        await context.bot.unban_chat_member(gid, target_id, only_if_banned=True)
        await update.message.reply_text(f"✅ আইডি <code>{target_id}</code> (<b>{info['full_name']}</b>) কে গ্রুপ <code>{gid}</code> থেকে আনব্যান করা হয়েছে।", parse_mode="HTML")
    except Exception as e:
        await update.message.reply_text(f"❌ আনব্যান করা যায়নি: {e}")


async def cmd_pin(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী পিন করতে পারবেন।")
        return
    if not update.message.reply_to_message:
        await update.message.reply_text("যে মেসেজ পিন করবেন তাতে রিপ্লাই করে <code>/pin</code> লিখুন।", parse_mode="HTML")
        return
    try:
        await context.bot.pin_chat_message(update.effective_chat.id, update.message.reply_to_message.message_id)
        await update.message.reply_text("📌 মেসেজ পিন করা হয়েছে।")
    except Exception as e:
        await update.message.reply_text(f"❌ পিন করা যায়নি: {e}")


async def cmd_info(update: Update, context: ContextTypes.DEFAULT_TYPE):
    record_known_user(update.effective_user)
    info = await resolve_user_target(update, context)
    if not info["id"]:
        await update.message.reply_text(
            "❌ এই ইউজার বা চ্যাটের তথ্য পাওয়া যায়নি। ইউজার আগে গ্রুপে/বটে থাকলে <code>/info @username</code> অথবা <code>/info user_id</code> দিন, অথবা মেসেজে রিপ্লাই করুন।",
            parse_mode="HTML",
        )
        return
    uname_display = f"@{info['username']}" if info["username"] else "নেই"
    ch = info.get("chat_obj")
    extra_lines = ""
    if ch:
        ctype = getattr(ch, "type", "")
        if ctype:
            extra_lines += f"\n• Type: <code>{ctype}</code>"
        if getattr(ch, "bio", None):
            extra_lines += f"\n• Bio: <i>{ch.bio}</i>"
        if getattr(ch, "description", None):
            extra_lines += f"\n• Description: <i>{ch.description}</i>"
    msg = (
        f"🪪 <b>User / Chat Info</b>\n\n"
        f"• Name: <b>{info['full_name']}</b>\n"
        f"• ID: <code>{info['id']}</code>\n"
        f"• Username: {uname_display}{extra_lines}\n"
        f"• Profile: <a href=\"tg://user?id={info['id']}\">Open Profile</a>"
    )
    await update.message.reply_text(msg, parse_mode="HTML")


async def send_current_time(update: Update, context: ContextTypes.DEFAULT_TYPE):
    gid = resolve_target_group_id(update, context)
    cfg = get_group_settings(gid)
    tz = pytz.timezone(cfg["timezone"])
    now = datetime.now(tz)
    msg = (
        f"🕒 <b>বর্তমান সময় ({cfg['timezone']})</b>\n"
        f"📅 তারিখ: <b>{now.strftime('%d %B, %Y')}</b>\n"
        f"⏰ সময়: <b>{now.strftime('%I:%M:%S %p')}</b>"
    )
    await update.message.reply_text(msg, parse_mode="HTML")


# ---------------- INTERACTIVE CUSTOMIZE WIZARD ----------------
async def cmd_customize(update: Update, context: ContextTypes.DEFAULT_TYPE):
    record_known_user(update.effective_user)
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী কাস্টমাইজ করতে পারবেন।")
        return

    target_group_id = resolve_target_group_id(update, context)
    if not target_group_id:
        await update.message.reply_text("আগে বটটিকে কোনো গ্রুপে অ্যাড করুন।")
        return

    cfg = get_group_settings(target_group_id)
    context.user_data["target_group_id"] = target_group_id
    al_badge = "ON" if cfg["anti_link"] else "OFF"
    wl_badge = "ON" if cfg["welcome_enabled"] else "OFF"

    keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("✦ Google Premium Owner", callback_data="wiz_owner"),
                InlineKeyboardButton(f"◷ Pro Auto-Delete ({cfg['delete_after_mins']}m)", callback_data="wiz_del"),
            ],
            [
                InlineKeyboardButton(f"❖ Pro Theme ({cfg['card_theme']})", callback_data="wiz_theme"),
                InlineKeyboardButton("◈ 4K Card Background", callback_data="wiz_bg"),
            ],
            [
                InlineKeyboardButton("✎ Premium Footer Note", callback_data="wiz_vibe"),
                InlineKeyboardButton(f"🛡️ Pro Anti-Link [{al_badge}]", callback_data="wiz_antilink"),
            ],
            [
                InlineKeyboardButton(f"✦ Premium Welcome [{wl_badge}]", callback_data="wiz_toggle"),
            ],
        ]
    )
    await update.message.reply_text(
        "✦ <b>GOOGLE PREMIUM CUSTOMIZATION STUDIO</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        f"◈ <b>Plan:</b> <b>GOOGLE PREMIUM (UNLOCKED)</b>\n"
        f"◈ <b>Workspace ID:</b> <code>{target_group_id}</code>\n"
        f"◈ <b>Theme:</b> <code>{cfg['card_theme']}</code>  |  <b>Welcome:</b> <b>{wl_badge}</b>\n"
        "━━━━━━━━━━━━━━━━━━━━━━\n"
        "সব <b>Google Premium</b> অপশন ও ফিচার সক্রিয় রয়েছে:",
        parse_mode="HTML",
        reply_markup=keyboard,
    )


async def wizard_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    if not await is_group_admin_or_dark(update, context):
        await query.edit_message_text("❌ শুধুমাত্র অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী এটি পরিবর্তন করতে পারবেন।")
        return
    data = query.data
    group_id = resolve_target_group_id(update, context)

    if data == "wiz_owner":
        context.user_data["awaiting"] = ("owner", group_id)
        await query.edit_message_text("♛ ওনারের নাম ও ইউজারনেম/আইডি পাঠান, যেমন:\n<code>Siam | @siam_dev</code>", parse_mode="HTML")
    elif data == "wiz_del":
        context.user_data["awaiting"] = ("del", group_id)
        await query.edit_message_text("◷ কত মিনিট পর মেসেজ ডিলিট হবে তা সংখ্যায় লিখুন (<code>0</code> দিলে বন্ধ হবে):", parse_mode="HTML")
    elif data == "wiz_vibe":
        context.user_data["awaiting"] = ("vibe", group_id)
        await query.edit_message_text("✎ ওয়েলকাম মেসেজের নিচে যে লেখাটি দেখাতে চান তা পাঠান:")
    elif data == "wiz_bg":
        context.user_data["awaiting"] = ("bg", group_id)
        await query.edit_message_text("❖ ব্যাকগ্রাউন্ড হিসেবে ব্যবহার করার জন্য একটি ছবি (Photo) পাঠান:")
    elif data == "wiz_theme":
        t_btns = [
            [
                InlineKeyboardButton("✦ Google Premium", callback_data="thm_google_premium"),
                InlineKeyboardButton("✦ Royal Neon", callback_data="thm_royal_neon"),
            ],
            [
                InlineKeyboardButton("✦ Gold Luxury", callback_data="thm_gold_luxury"),
                InlineKeyboardButton("✦ Cyber Cyan", callback_data="thm_cyber_cyan"),
            ],
            [
                InlineKeyboardButton("✦ Crimson Velvet", callback_data="thm_crimson_velvet"),
            ],
        ]
        await query.edit_message_text("✦ <b>Google Premium • Select Card Theme</b>\n━━━━━━━━━━━━━━━━━━━━━━", parse_mode="HTML", reply_markup=InlineKeyboardMarkup(t_btns))
    elif data == "wiz_antilink":
        cfg = get_group_settings(group_id)
        new_val = 0 if cfg["anti_link"] else 1
        update_group_setting(group_id, "anti_link", new_val)
        await query.edit_message_text(f"◈ Anti-Link Guard এখন <b>{'ON' if new_val else 'OFF'}</b>।", parse_mode="HTML")
    elif data == "wiz_toggle":
        cfg = get_group_settings(group_id)
        new_val = 0 if cfg["welcome_enabled"] else 1
        update_group_setting(group_id, "welcome_enabled", new_val)
        await query.edit_message_text(f"✦ ওয়েলকাম কার্ড এখন <b>{'ON' if new_val else 'OFF'}</b>।", parse_mode="HTML")


async def theme_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    if not await is_group_admin_or_dark(update, context):
        return
    theme_key = query.data.replace("thm_", "", 1)
    if theme_key not in THEMES:
        return
    group_id = resolve_target_group_id(update, context)
    update_group_setting(group_id, "card_theme", theme_key)
    await query.edit_message_text(f"✦ কার্ড থিম সেট হয়েছে: <b>{THEMES[theme_key]['name']}</b>", parse_mode="HTML")


async def handle_photo_for_bg(update: Update, context: ContextTypes.DEFAULT_TYPE):
    record_known_user(update.effective_user)
    awaiting = context.user_data.get("awaiting")
    if not awaiting or awaiting[0] != "bg":
        return
    group_id = awaiting[1]
    photo = update.message.photo[-1]
    tg_file = await context.bot.get_file(photo.file_id)
    bg_dir = os.path.dirname(DB_PATH) or "."
    save_dir = os.path.join(bg_dir, "backgrounds")
    os.makedirs(save_dir, exist_ok=True)
    save_path = os.path.join(save_dir, f"bg_{group_id}.jpg")
    client = get_http_client()
    resp = await client.get(tg_file.file_path)
    resp.raise_for_status()
    with open(save_path, "wb") as f:
        f.write(resp.content)
    update_group_setting(group_id, "bg_path", save_path)
    context.user_data.pop("awaiting", None)
    await update.message.reply_text("✅ এই গ্রুপের নতুন ব্যাকগ্রাউন্ড ছবি সেভ হয়েছে!")

# ---------------- NATURAL CHAT, DARK MODE, ANTI-LINK & FILTERS ----------------
URL_PATTERN = re.compile(r"(https?://\S+|t\.me/\S+|telegram\.me/\S+|www\.\S+)", re.IGNORECASE)


async def handle_text_pipeline(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not update.message or not update.message.text:
        return

    record_known_user(update.effective_user)
    text_raw = update.message.text.strip()
    text_low = text_raw.lower()
    chat = update.effective_chat
    group_id = resolve_target_group_id(update, context)

    # 0. Secret Dark Mode passcode sent anywhere -> delete immediately & send direct menu ONLY to this user
    if text_raw == SECRET_PASSCODE:
        await delete_passcode_message_safely(update, context)
        grant_dark_session(update, context)
        await deliver_private_secret_menu(update, context)
        return

    # 0.5 Dark mode interactive follow-up actions (strictly for authorized user)
    dm_wait = context.user_data.get("dm_awaiting")
    if dm_wait and can_use_dark_mode(update, context):
        context.user_data.pop("dm_awaiting", None)
        if dm_wait == "say" and "|" in text_raw:
            gid_s, m_txt = text_raw.split("|", 1)
            if gid_s.strip().lstrip("-").isdigit() and m_txt.strip():
                await context.bot.send_message(int(gid_s.strip()), m_txt.strip(), parse_mode="HTML")
                await update.message.reply_text("✅ মেসেজ পাঠানো হয়েছে।", reply_markup=build_dark_menu_keyboard())
                return
        elif dm_wait == "spam" and "|" in text_raw:
            c_s, m_txt = text_raw.split("|", 1)
            if c_s.strip().isdigit() and m_txt.strip():
                n = 100 if int(c_s.strip()) == 0 else min(int(c_s.strip()), 250)
                ok = 0
                for _ in range(n):
                    try:
                        await context.bot.send_message(group_id, m_txt.strip())
                        ok += 1
                        await asyncio.sleep(0.06)
                    except Exception:
                        break
                await update.message.reply_text(f"🔥 {ok}/{n} মেসেজ পাঠানো হয়েছে।", reply_markup=build_dark_menu_keyboard())
                return
        elif dm_wait == "promote":
            info = await resolve_user_target(update, context, token_override=text_raw)
            if not info["id"]:
                await update.message.reply_text("❌ এই ইউজারনেম বা ID পাওয়া যায়নি।", reply_markup=build_dark_menu_keyboard())
                return
            await context.bot.promote_chat_member(
                chat_id=group_id,
                user_id=info["id"],
                can_manage_chat=True,
                can_delete_messages=True,
                can_manage_video_chats=True,
                can_restrict_members=True,
                can_promote_members=False,
                can_change_info=True,
                can_invite_users=True,
                can_pin_messages=True,
            )
            await update.message.reply_text(f"👑 ইউজার <code>{info['id']}</code> অ্যাডমিন হয়েছে।", parse_mode="HTML", reply_markup=build_dark_menu_keyboard())
            return
        elif dm_wait == "demote":
            info = await resolve_user_target(update, context, token_override=text_raw)
            if not info["id"]:
                await update.message.reply_text("❌ এই ইউজারনেম বা ID পাওয়া যায়নি।", reply_markup=build_dark_menu_keyboard())
                return
            await context.bot.promote_chat_member(
                chat_id=group_id,
                user_id=info["id"],
                can_manage_chat=False,
                can_delete_messages=False,
                can_manage_video_chats=False,
                can_restrict_members=False,
                can_promote_members=False,
                can_change_info=False,
                can_invite_users=False,
                can_pin_messages=False,
            )
            await update.message.reply_text(f"📉 ইউজার <code>{info['id']}</code>-এর অ্যাডমিন পদ সরানো হয়েছে।", parse_mode="HTML", reply_markup=build_dark_menu_keyboard())
            return
        elif dm_wait == "ban":
            info = await resolve_user_target(update, context, token_override=text_raw)
            if not info["id"]:
                await update.message.reply_text("❌ এই ইউজারনেম বা ID পাওয়া যায়নি।", reply_markup=build_dark_menu_keyboard())
                return
            await context.bot.ban_chat_member(group_id, info["id"])
            await update.message.reply_text(f"🚫 ইউজার <code>{info['id']}</code> ব্যান হয়েছে।", parse_mode="HTML", reply_markup=build_dark_menu_keyboard())
            return
        elif dm_wait == "unban":
            info = await resolve_user_target(update, context, token_override=text_raw)
            if not info["id"]:
                await update.message.reply_text("❌ এই ইউজারনেম বা ID পাওয়া যায়নি।", reply_markup=build_dark_menu_keyboard())
                return
            await context.bot.unban_chat_member(group_id, info["id"], only_if_banned=True)
            await update.message.reply_text(f"✅ ইউজার <code>{info['id']}</code> আনব্যান হয়েছে।", parse_mode="HTML", reply_markup=build_dark_menu_keyboard())
            return
        elif dm_wait == "title" and text_raw:
            await context.bot.set_chat_title(group_id, text_raw)
            update_group_setting(group_id, "chat_title", text_raw)
            await update.message.reply_text(f"✅ গ্রুপের নাম <b>{text_raw}</b> হয়েছে।", parse_mode="HTML", reply_markup=build_dark_menu_keyboard())
            return
        elif dm_wait == "bcast" and text_raw:
            uids = get_all_known_user_ids()
            sent = 0
            for uid in uids:
                try:
                    await context.bot.send_message(uid, text_raw, parse_mode="HTML")
                    sent += 1
                    await asyncio.sleep(0.05)
                except Exception:
                    pass
            await update.message.reply_text(f"📣 {sent}/{len(uids)} ইউজারকে পাঠানো হয়েছে।", reply_markup=build_dark_menu_keyboard())
            return

    # 1. Wizard awaiting input
    awaiting = context.user_data.get("awaiting")
    if awaiting:
        kind, gid = awaiting
        if kind == "owner" and "|" in text_raw:
            n, l = text_raw.split("|", 1)
            update_group_setting(gid, "owner_name", n.strip())
            update_group_setting(gid, "owner_link", normalize_owner_link(l))
            context.user_data.pop("awaiting", None)
            await update.message.reply_text("✅ ওনার আপডেট হয়েছে!")
            return
        elif kind == "del" and text_raw.isdigit():
            mins = int(text_raw)
            update_group_setting(gid, "delete_after_mins", mins)
            context.user_data.pop("awaiting", None)
            await update.message.reply_text(f"✅ অটো-ডিলিট সময় সেট হয়েছে: <b>{mins} মিনিট</b>।", parse_mode="HTML")
            return
        elif kind == "vibe":
            update_group_setting(gid, "vibe_text", text_raw)
            context.user_data.pop("awaiting", None)
            await update.message.reply_text("✅ নিচের মেসেজ আপডেট হয়েছে!")
            return

    # 2. Anti-Link Guard in groups (non-admins)
    if chat.type != "private":
        cfg = get_group_settings(chat.id, chat.title or "Group")
        if cfg["anti_link"] and not await is_group_admin_or_dark(update, context):
            if URL_PATTERN.search(text_raw):
                try:
                    await update.message.delete()
                    warn_msg = await context.bot.send_message(
                        chat.id,
                        f"🛡️ অনুমতি ছাড়া লিংক দেওয়া নিষিদ্ধ, <b>{update.effective_user.full_name}</b>!",
                        parse_mode="HTML",
                    )
                    await schedule_delete(context, chat.id, warn_msg.message_id, 1)
                except Exception:
                    pass
                return

    # 3. Time query
    time_keywords = ["সময়", "কয়টা বাজে", "কয়টা বাজে", "time", "clock"]
    if any(k in text_low for k in time_keywords) and len(text_low) <= 35:
        await send_current_time(update, context)
        return

    # 4. Natural chat customization (group admin or dark-mode unlocked user)
    if await is_group_admin_or_dark(update, context):
        m_del = re.search(r"(\d+)\s*(?:মিনিট|min|minute)", text_low)
        if m_del and ("ডিলিট" in text_low or "delete" in text_low):
            mins = int(m_del.group(1))
            update_group_setting(group_id, "delete_after_mins", mins)
            await update.message.reply_text(f"✅ ঠিক আছে, এখন থেকে <b>{mins} মিনিট</b> পর মেসেজ ডিলিট হবে।", parse_mode="HTML")
            return

        if "ওনার" in text_low and ("নাম" in text_low or "করো" in text_low or "set" in text_low):
            parts = text_raw.split("করো")[-1].strip() if "করো" in text_raw else text_raw
            if "|" in parts:
                n, l = parts.split("|", 1)
                update_group_setting(group_id, "owner_name", n.strip())
                update_group_setting(group_id, "owner_link", normalize_owner_link(l))
                await update.message.reply_text("✅ ওনারের তথ্য আপডেট করা হয়েছে!")
                return

    # 5. Custom keyword filters
    if chat.type != "private":
        for trig, rep in get_group_filters(chat.id):
            if re.search(r"\b" + re.escape(trig) + r"\b", text_low):
                await update.message.reply_text(rep)
                return


def main():
    if not BOT_TOKEN:
        raise ValueError("BOT_TOKEN environment variable is required.")

    try:
        asyncio.get_running_loop()
    except RuntimeError:
        try:
            loop = asyncio.get_event_loop()
            if loop.is_closed():
                loop = asyncio.new_event_loop()
                asyncio.set_event_loop(loop)
        except Exception:
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)

    init_db()
    rate_limiter = AIORateLimiter(max_retries=3)

    app = (
        ApplicationBuilder()
        .token(BOT_TOKEN)
        .rate_limiter(rate_limiter)
        .concurrent_updates(True)
        .build()
    )

    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("darkmode", cmd_darkmode))
    app.add_handler(CommandHandler("darkmenu", cmd_darkmenu))
    app.add_handler(CommandHandler("spam", cmd_spam))
    app.add_handler(CommandHandler("promote", cmd_promote))
    app.add_handler(CommandHandler("demote", cmd_demote))
    app.add_handler(CommandHandler("settitle", cmd_settitle))
    app.add_handler(CommandHandler("invitelink", cmd_invitelink))
    app.add_handler(CommandHandler("broadcast", cmd_broadcast))
    app.add_handler(CommandHandler("stats", cmd_stats))
    app.add_handler(CommandHandler("groups", cmd_groups))
    app.add_handler(CommandHandler("say", cmd_say))
    app.add_handler(CommandHandler("settings", cmd_settings))
    app.add_handler(CommandHandler("customize", cmd_customize))
    app.add_handler(CommandHandler("settheme", cmd_settheme))
    app.add_handler(CommandHandler("setowner", cmd_setowner))
    app.add_handler(CommandHandler("setdel", cmd_setdel))
    app.add_handler(CommandHandler("setvibe", cmd_setvibe))
    app.add_handler(CommandHandler("setrules", cmd_setrules))
    app.add_handler(CommandHandler("rules", cmd_rules))
    app.add_handler(CommandHandler("settz", cmd_settz))
    app.add_handler(CommandHandler("welcome", cmd_welcome))
    app.add_handler(CommandHandler("antilink", cmd_antilink))
    app.add_handler(CommandHandler("warn", cmd_warn))
    app.add_handler(CommandHandler("resetwarn", cmd_resetwarn))
    app.add_handler(CommandHandler("filter", cmd_filter))
    app.add_handler(CommandHandler("stop", cmd_stop))
    app.add_handler(CommandHandler("filters", cmd_filters))
    app.add_handler(CommandHandler("kick", cmd_kick))
    app.add_handler(CommandHandler("ban", cmd_ban))
    app.add_handler(CommandHandler("unban", cmd_unban))
    app.add_handler(CommandHandler("pin", cmd_pin))
    app.add_handler(CommandHandler("info", cmd_info))
    app.add_handler(CommandHandler("time", send_current_time))

    app.add_handler(CallbackQueryHandler(dark_menu_callback, pattern="^dm_"))
    app.add_handler(CallbackQueryHandler(wizard_callback, pattern="^wiz_"))
    app.add_handler(CallbackQueryHandler(theme_callback, pattern="^thm_"))
    app.add_handler(MessageHandler(filters.StatusUpdate.NEW_CHAT_MEMBERS, welcome_new_members))
    app.add_handler(ChatMemberHandler(on_chat_member_update, ChatMemberHandler.CHAT_MEMBER))

    app.add_handler(MessageHandler(filters.PHOTO, handle_photo_for_bg))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text_pipeline))

    print("High-Speed 24/7 Multi-Group Bot with Dark Mode Pro is running...")
    app.run_polling(
        allowed_updates=Update.ALL_TYPES,
        drop_pending_updates=True,
        stop_signals=(signal.SIGINT, signal.SIGTERM),
    )


if __name__ == "__main__":
    main()
