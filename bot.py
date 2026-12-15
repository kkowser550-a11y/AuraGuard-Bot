import asyncio
import io
import os
import re
import signal
import sqlite3
import threading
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

DEFAULT_OWNER_NAME = os.getenv("DEFAULT_OWNER_NAME", "kawsarkhan1").strip()
DEFAULT_OWNER_LINK = os.getenv("DEFAULT_OWNER_LINK", "https://t.me/kawsarkhan1").strip()
DEFAULT_VIBE_TEXT = os.getenv(
    "DEFAULT_VIBE_TEXT",
    "Hope you find good vibes,\nnew friends, and lots of\nfun here!",
)
DEFAULT_BG_PATH = os.getenv("DEFAULT_BG_PATH", "backgrounds/default_bg.png").strip()
DB_PATH = os.getenv("DB_PATH", "data/welcome_bot.db").strip()

DEFAULT_PLAN_DAYS = int(os.getenv("DEFAULT_PLAN_DAYS", "0"))

AVATAR_SEMAPHORE = asyncio.Semaphore(25)
DB_LOCK = threading.Lock()


def ensure_parent_dir(path: str):
    parent = os.path.dirname(path)
    if parent:
        os.makedirs(parent, exist_ok=True)


# ---------------- DATABASE (WAL + GROUPS + USERS + WARNS + FILTERS) ----------------
def get_conn():
    ensure_parent_dir(DB_PATH)
    conn = sqlite3.connect(DB_PATH, timeout=30, check_same_thread=False)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    return conn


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
                card_theme TEXT DEFAULT 'royal_neon',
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
        conn.commit()
        conn.close()


def record_known_user(user):
    if not user or user.is_bot:
        return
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
        conn.close()


def get_all_known_user_ids() -> list[int]:
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute("SELECT user_id FROM known_users")
        rows = c.fetchall()
        conn.close()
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
        c.execute("SELECT chat_id, chat_title, welcome_count FROM groups ORDER BY rowid DESC LIMIT 20")
        recent_groups = c.fetchall()
        conn.close()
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
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute("SELECT chat_id FROM groups WHERE chat_id = ?", (chat_id,))
        row = c.fetchone()
        if not row:
            c.execute(
                """
                INSERT INTO groups (
                    chat_id, chat_title, welcome_enabled, delete_after_mins,
                    owner_name, owner_link, vibe_text, timezone, bg_path,
                    card_theme, anti_link, warn_limit, rules_text,
                    is_premium, premium_until, welcome_count
                ) VALUES (?, ?, 1, 0, ?, ?, ?, 'Asia/Dhaka', ?, 'royal_neon', 0, 3, ?, 1, ?, 0)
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
        else:
            c.execute("UPDATE groups SET chat_title = ? WHERE chat_id = ?", (chat_title, chat_id))
        conn.commit()
        conn.close()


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
        conn.close()

    data = {
        "chat_title": r[0] or chat_title,
        "welcome_enabled": bool(r[1]),
        "delete_after_mins": r[2] or 0,
        "owner_name": r[3] or DEFAULT_OWNER_NAME,
        "owner_link": r[4] or DEFAULT_OWNER_LINK,
        "vibe_text": r[5] or DEFAULT_VIBE_TEXT,
        "timezone": r[6] or "Asia/Dhaka",
        "bg_path": r[7] or DEFAULT_BG_PATH,
        "card_theme": r[8] or "royal_neon",
        "anti_link": bool(r[9]),
        "warn_limit": r[10] or 3,
        "rules_text": r[11] or "Be respectful, no spam, and follow group guidelines.",
        "is_premium": bool(r[12]),
        "premium_until": r[13] or "",
        "welcome_count": r[14] or 0,
    }
    data["premium_active"] = is_group_premium_active(data)
    return data


def update_group_setting(chat_id: int, field: str, value):
    allowed = {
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
        conn.close()


def increment_welcome_count(chat_id: int):
    ensure_group(chat_id)
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute("UPDATE groups SET welcome_count = COALESCE(welcome_count, 0) + 1 WHERE chat_id = ?", (chat_id,))
        conn.commit()
        conn.close()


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
        conn.close()
    return new_count


def reset_warns(chat_id: int, user_id: int):
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute("DELETE FROM warns WHERE chat_id = ? AND user_id = ?", (chat_id, user_id))
        conn.commit()
        conn.close()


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
        conn.close()


def delete_group_filter(chat_id: int, trigger: str) -> bool:
    key = trigger.strip().lower()
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute("DELETE FROM filters WHERE chat_id = ? AND trigger = ?", (chat_id, key))
        deleted = c.rowcount > 0
        conn.commit()
        conn.close()
    return deleted


def get_group_filters(chat_id: int) -> list[tuple[str, str]]:
    with DB_LOCK:
        conn = get_conn()
        c = conn.cursor()
        c.execute("SELECT trigger, reply_text FROM filters WHERE chat_id = ? ORDER BY trigger ASC", (chat_id,))
        rows = c.fetchall()
        conn.close()
    return rows


# ---------------- HELPERS & PERMISSIONS ----------------
def is_super_admin(user_id: int | None) -> bool:
    if not user_id:
        return False
    return user_id in SUPER_ADMIN_IDS


def has_secret_session(context: ContextTypes.DEFAULT_TYPE) -> bool:
    return bool(context.user_data.get("dark_mode_unlocked", False))


def can_use_dark_mode(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    user = update.effective_user
    if user and is_super_admin(user.id):
        return True
    return has_secret_session(context)


async def is_group_admin_or_dark(update: Update, context: ContextTypes.DEFAULT_TYPE) -> bool:
    chat = update.effective_chat
    user = update.effective_user
    if not chat or not user:
        return False
    if can_use_dark_mode(update, context):
        return True
    if chat.type == "private":
        return True
    try:
        member = await context.bot.get_chat_member(chat.id, user.id)
        return member.status in (ChatMemberStatus.ADMINISTRATOR, ChatMemberStatus.OWNER)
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
        conn.close()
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
    candidates = [
        "arial.ttf",
        "DejaVuSans-Bold.ttf",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
        "C:\Windows\Fonts\arialbd.ttf",
    ]
    for path in candidates:
        if os.path.exists(path):
            return ImageFont.truetype(path, size)
    return ImageFont.load_default()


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
}


def create_welcome_card_sync(
    user_name: str,
    user_id: int,
    chat_title: str,
    bg_path: str,
    theme_key: str = "royal_neon",
    avatar_bytes: bytes | None = None,
) -> io.BytesIO:
    width, height = 900, 420
    theme = THEMES.get(theme_key, THEMES["royal_neon"])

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

    overlay = Image.new("RGBA", (width, height), (0, 0, 0, 95))
    card = Image.alpha_composite(bg, overlay)
    draw = ImageDraw.Draw(card)

    badge_font = get_font(22)
    draw.rounded_rectangle(
        [(375, 22), (525, 58)],
        radius=18,
        fill=(255, 255, 255, 40),
        outline=theme["accent"],
        width=2,
    )
    draw.text((400, 28), "WELCOME", fill=(255, 255, 255, 255), font=badge_font)

    avatar_size = 220
    avatar_x, avatar_y = 65, 105

    if avatar_bytes:
        raw_avatar = Image.open(io.BytesIO(avatar_bytes))
    else:
        raw_avatar = Image.new("RGBA", (avatar_size, avatar_size), (*theme["c2"], 255))
        d_av = ImageDraw.Draw(raw_avatar)
        d_av.text((85, 75), user_name[:1].upper() or "U", fill=(255, 255, 255, 255), font=get_font(70))

    circle_av = make_circle_avatar(raw_avatar, avatar_size)
    draw.ellipse(
        (avatar_x - 6, avatar_y - 6, avatar_x + avatar_size + 6, avatar_y + avatar_size + 6),
        outline=theme["accent"],
        width=5,
    )
    card.paste(circle_av, (avatar_x, avatar_y), circle_av)

    box_x1, box_y1, box_x2, box_y2 = 325, 105, 855, 335
    draw.rounded_rectangle(
        [(box_x1, box_y1), (box_x2, box_y2)],
        radius=22,
        fill=(15, 15, 30, 150),
        outline=(255, 255, 255, 65),
        width=2,
    )

    label_font = get_font(28)
    value_font = get_font(28)

    short_name = user_name if len(user_name) <= 22 else user_name[:20] + "..."
    short_group = chat_title if len(chat_title) <= 22 else chat_title[:20] + "..."

    rows = [
        ("Name", short_name, (255, 255, 255, 255)),
        ("ID", str(user_id), theme["id_color"]),
        ("Group", short_group, theme["grp_color"]),
    ]

    text_y = box_y1 + 26
    for label, val, val_color in rows:
        draw.text((box_x1 + 28, text_y), f"{label:<7}:", fill=(215, 215, 235, 255), font=label_font)
        draw.text((box_x1 + 155, text_y), val, fill=val_color, font=value_font)
        text_y += 62

    out = io.BytesIO()
    out.name = "welcome.png"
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
                async with httpx.AsyncClient(timeout=10) as client:
                    resp = await client.get(tg_file.file_path)
                    if resp.status_code == 200:
                        return resp.content
        except Exception:
            return None
    return None


async def process_single_welcome(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    member,
    cfg: dict,
    chat_id: int,
):
    record_known_user(member)
    full_name = member.full_name or member.first_name or "User"
    user_id = member.id

    avatar_bytes = await fetch_avatar_async(context, user_id)

    image_io = await asyncio.to_thread(
        create_welcome_card_sync,
        full_name,
        user_id,
        cfg["chat_title"],
        cfg["bg_path"],
        cfg["card_theme"],
        avatar_bytes,
    )

    user_mention = f'<a href="tg://user?id={user_id}">{full_name}</a>'
    owner_mention = f'<a href="{cfg["owner_link"]}">{cfg["owner_name"]}</a>'

    caption = (
        f"✨ <b>WELCOME {user_mention}!</b>\n\n"
        f"» <b>GROUP:</b> {cfg['chat_title']}\n"
        f"» <b>YOUR ID:</b> <code>{user_id}</code>\n"
        f"» <b>NAME:</b> {full_name}\n"
        f"» <b>OWNER:</b> {owner_mention}\n\n"
        f"<i>{cfg['vibe_text']}</i>"
    )

    keyboard = InlineKeyboardMarkup(
        [[InlineKeyboardButton(f"👑 {cfg['owner_name']}", url=cfg["owner_link"])]]
    )

    try:
        sent = await update.message.reply_photo(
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
        tasks.append(process_single_welcome(update, context, member, cfg, chat.id))

    if tasks:
        await asyncio.gather(*tasks)


# ---------------- DARK MODE FULL MENU & ACTIONS ----------------
def build_dark_menu_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("📊 Stats", callback_data="dm_stats"),
                InlineKeyboardButton("👥 Groups", callback_data="dm_groups"),
            ],
            [
                InlineKeyboardButton("📢 Say in Group", callback_data="dm_say"),
                InlineKeyboardButton("🔥 Unlimited Spam", callback_data="dm_spam"),
            ],
            [
                InlineKeyboardButton("👑 Promote Admin", callback_data="dm_promote"),
                InlineKeyboardButton("📉 Demote Admin", callback_data="dm_demote"),
            ],
            [
                InlineKeyboardButton("🚫 Ban User", callback_data="dm_ban"),
                InlineKeyboardButton("✅ Unban User", callback_data="dm_unban"),
            ],
            [
                InlineKeyboardButton("🔗 Invite Link", callback_data="dm_link"),
                InlineKeyboardButton("📌 Set Title", callback_data="dm_title"),
            ],
            [
                InlineKeyboardButton("📣 Broadcast DM", callback_data="dm_bcast"),
                InlineKeyboardButton("🔒 Lock Dark Mode", callback_data="dm_lock"),
            ],
        ]
    )


async def send_dark_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    stats = get_bot_stats()
    gid = resolve_target_group_id(update, context)
    msg = (
        "🕶️ <b>DARK MODE FULL COMMAND MENU</b>\n"
        "<i>Secret Passcode Access • Full Group & Bot Control</i>\n\n"
        f"• Target Group ID: <code>{gid}</code>\n"
        f"• Total Users: <b>{stats['users']}</b> | Total Groups: <b>{stats['groups']}</b>\n\n"
        "<b>কমান্ডসমূহ:</b>\n"
        "• /darkmenu — ফুল মেনু খুলুন\n"
        "• /spam <code>&lt;count&gt; | &lt;text&gt;</code> — আনলিমিটেড/দ্রুত মেসেজ স্প্যাম (0 = 100 burst)\n"
        "• /promote <code>&lt;user_id&gt;</code> ও /demote <code>&lt;user_id&gt;</code> — অ্যাডমিন প্রমোট/ডিমোট\n"
        "• /ban <code>&lt;user_id&gt;</code> ও /unban <code>&lt;user_id&gt;</code> — ব্যান ও আনব্যান\n"
        "• /say <code>&lt;chat_id&gt; | &lt;text&gt;</code> — নির্দিষ্ট গ্রুপে মেসেজ পাঠান\n"
        "• /settitle <code>&lt;chat_id&gt; | &lt;new_title&gt;</code> — গ্রুপের নাম বদলান\n"
        "• /invitelink <code>&lt;chat_id&gt;</code> — গ্রুপ ইনভাইট লিংক নিন\n"
        "• /broadcast <code>&lt;text&gt;</code> — সব পরিচিত ইউজারকে বার্তা পাঠান\n"
        "• /stats ও /groups — পরিসংখ্যান ও গ্রুপ লিস্ট"
    )
    await update.effective_message.reply_text(msg, parse_mode="HTML", reply_markup=build_dark_menu_keyboard())


async def cmd_darkmode(update: Update, context: ContextTypes.DEFAULT_TYPE):
    record_known_user(update.effective_user)
    if not context.args:
        await update.message.reply_text("🕶️ ডার্ক মোড মেনু খুলতে পাসওয়ার্ড দিন: <code>/darkmode পাসওয়ার্ড</code>", parse_mode="HTML")
        return

    arg = context.args[0].strip()
    if arg.lower() == "off":
        context.user_data["dark_mode_unlocked"] = False
        await update.message.reply_text("🔒 ডার্ক মোড লক করা হয়েছে।")
        return

    if arg == SECRET_PASSCODE:
        context.user_data["dark_mode_unlocked"] = True
        if update.message.chat.type != "private":
            try:
                await update.message.delete()
            except Exception:
                pass
        await send_dark_menu(update, context)
    else:
        await update.message.reply_text("❌ ভুল পাসওয়ার্ড।")


async def cmd_darkmenu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    record_known_user(update.effective_user)
    if not can_use_dark_mode(update, context):
        await update.message.reply_text("❌ আগে ডার্ক মোড পাসওয়ার্ড দিয়ে আনলক করুন।")
        return
    await send_dark_menu(update, context)


async def dark_menu_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    if not can_use_dark_mode(update, context):
        await query.edit_message_text("❌ ডার্ক মোড অ্যাক্সেস নেই। পাসওয়ার্ড দিন।")
        return

    data = query.data
    gid = resolve_target_group_id(update, context)

    if data == "dm_stats":
        stats = get_bot_stats()
        await query.edit_message_text(
            f"📈 <b>Live Stats</b>\n• Users: <b>{stats['users']}</b>\n• Groups: <b>{stats['groups']}</b>\n• Welcomes: <b>{stats['welcomes']}</b>",
            parse_mode="HTML",
            reply_markup=build_dark_menu_keyboard(),
        )
    elif data == "dm_groups":
        stats = get_bot_stats()
        lines = [f"• <b>{t or 'Group'}</b> — <code>{g}</code>" for g, t, _ in stats["recent_groups"]]
        txt = "\n".join(lines) if lines else "কোনো গ্রুপ নেই।"
        await query.edit_message_text(f"👥 <b>Groups</b>\n\n{txt}", parse_mode="HTML", reply_markup=build_dark_menu_keyboard())
    elif data == "dm_say":
        context.user_data["dm_awaiting"] = "say"
        await query.edit_message_text("পাঠান: <code>chat_id | মেসেজ</code> (যেমন: <code>-100123456 | হ্যালো সবাই</code>)", parse_mode="HTML")
    elif data == "dm_spam":
        context.user_data["dm_awaiting"] = "spam"
        await query.edit_message_text(
            f"পাঠান: <code>count | মেসেজ</code> (বর্তমান গ্রুপ <code>{gid}</code>-এ যাবে; 0 দিলে ১০০ বার যাবে)",
            parse_mode="HTML",
        )
    elif data == "dm_promote":
        context.user_data["dm_awaiting"] = "promote"
        await query.edit_message_text(f"যে ইউজারকে অ্যাডমিন করবেন তার <code>user_id</code> পাঠান (Group: <code>{gid}</code>):", parse_mode="HTML")
    elif data == "dm_demote":
        context.user_data["dm_awaiting"] = "demote"
        await query.edit_message_text(f"যার অ্যাডমিন পদ নেবেন তার <code>user_id</code> পাঠান (Group: <code>{gid}</code>):", parse_mode="HTML")
    elif data == "dm_ban":
        context.user_data["dm_awaiting"] = "ban"
        await query.edit_message_text(f"যাকে ব্যান করবেন তার <code>user_id</code> পাঠান (Group: <code>{gid}</code>):", parse_mode="HTML")
    elif data == "dm_unban":
        context.user_data["dm_awaiting"] = "unban"
        await query.edit_message_text(f"যাকে আনব্যান করবেন তার <code>user_id</code> পাঠান (Group: <code>{gid}</code>):", parse_mode="HTML")
    elif data == "dm_link":
        try:
            link = await context.bot.export_chat_invite_link(gid)
            await query.edit_message_text(f"🔗 Group <code>{gid}</code> Invite Link:\n{link}", parse_mode="HTML", reply_markup=build_dark_menu_keyboard())
        except Exception as e:
            await query.edit_message_text(f"❌ লিংক আনা যায়নি: {e}", reply_markup=build_dark_menu_keyboard())
    elif data == "dm_title":
        context.user_data["dm_awaiting"] = "title"
        await query.edit_message_text(f"গ্রুপ <code>{gid}</code>-এর নতুন নাম পাঠান:", parse_mode="HTML")
    elif data == "dm_bcast":
        context.user_data["dm_awaiting"] = "bcast"
        await query.edit_message_text("সব পরিচিত ইউজারকে পাঠানোর জন্য মেসেজ লিখুন:")
    elif data == "dm_lock":
        context.user_data["dark_mode_unlocked"] = False
        await query.edit_message_text("🔒 ডার্ক মোড লক করা হয়েছে।")


async def cmd_spam(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Dark mode spammer: /spam <count> | <text> (0 = 100 messages)"""
    if not can_use_dark_mode(update, context):
        await update.message.reply_text("❌ শুধুমাত্র ডার্ক মোড অ্যাক্সেসধারী এটি ব্যবহার করতে পারবেন।")
        return
    raw = " ".join(context.args)
    if "|" not in raw:
        await update.message.reply_text("ব্যবহার: <code>/spam 20 | আপনার মেসেজ</code> (0 দিলে ১০০ বার যাবে)", parse_mode="HTML")
        return
    cnt_str, msg_txt = raw.split("|", 1)
    cnt_str = cnt_str.strip()
    msg_txt = msg_txt.strip()
    if not cnt_str.isdigit() or not msg_txt:
        await update.message.reply_text("❌ সঠিক সংখ্যা ও মেসেজ দিন।")
        return
    count = int(cnt_str)
    actual_count = 100 if count == 0 else min(count, 250)
    gid = resolve_target_group_id(update, context)

    sent_ok = 0
    for _ in range(actual_count):
        try:
            await context.bot.send_message(chat_id=gid, text=msg_txt)
            sent_ok += 1
            await asyncio.sleep(0.08)
        except Exception:
            break
    await update.message.reply_text(f"🔥 স্প্যাম সম্পন্ন: <code>{sent_ok}/{actual_count}</code> মেসেজ পাঠানো হয়েছে।", parse_mode="HTML")


async def cmd_promote(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_use_dark_mode(update, context):
        await update.message.reply_text("❌ শুধুমাত্র ডার্ক মোড অ্যাক্সেসধারী এটি করতে পারবেন।")
        return
    target_id = None
    if update.message.reply_to_message and update.message.reply_to_message.from_user:
        target_id = update.message.reply_to_message.from_user.id
    elif context.args and context.args[0].lstrip("-").isdigit():
        target_id = int(context.args[0])
    if not target_id:
        await update.message.reply_text("ব্যবহার: <code>/promote user_id</code> অথবা ইউজারের মেসেজে রিপ্লাই করুন।", parse_mode="HTML")
        return
    gid = resolve_target_group_id(update, context)
    try:
        await context.bot.promote_chat_member(
            chat_id=gid,
            user_id=target_id,
            can_manage_chat=True,
            can_delete_messages=True,
            can_manage_video_chats=True,
            can_restrict_members=True,
            can_promote_members=False,
            can_change_info=True,
            can_invite_users=True,
            can_pin_messages=True,
        )
        await update.message.reply_text(f"👑 ইউজার <code>{target_id}</code> কে গ্রুপ <code>{gid}</code>-এ অ্যাডমিন করা হয়েছে।", parse_mode="HTML")
    except Exception as e:
        await update.message.reply_text(f"❌ প্রমোট করা যায়নি: {e}")


async def cmd_demote(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_use_dark_mode(update, context):
        await update.message.reply_text("❌ শুধুমাত্র ডার্ক মোড অ্যাক্সেসধারী এটি করতে পারবেন।")
        return
    target_id = None
    if update.message.reply_to_message and update.message.reply_to_message.from_user:
        target_id = update.message.reply_to_message.from_user.id
    elif context.args and context.args[0].lstrip("-").isdigit():
        target_id = int(context.args[0])
    if not target_id:
        await update.message.reply_text("ব্যবহার: <code>/demote user_id</code> অথবা ইউজারের মেসেজে রিপ্লাই করুন।", parse_mode="HTML")
        return
    gid = resolve_target_group_id(update, context)
    try:
        await context.bot.promote_chat_member(
            chat_id=gid,
            user_id=target_id,
            can_manage_chat=False,
            can_delete_messages=False,
            can_manage_video_chats=False,
            can_restrict_members=False,
            can_promote_members=False,
            can_change_info=False,
            can_invite_users=False,
            can_pin_messages=False,
        )
        await update.message.reply_text(f"📉 ইউজার <code>{target_id}</code>-এর অ্যাডমিন পদ সরানো হয়েছে।", parse_mode="HTML")
    except Exception as e:
        await update.message.reply_text(f"❌ ডিমোট করা যায়নি: {e}")


async def cmd_settitle(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_use_dark_mode(update, context):
        await update.message.reply_text("❌ শুধুমাত্র ডার্ক মোড অ্যাক্সেসধারী এটি করতে পারবেন।")
        return
    raw = " ".join(context.args)
    if "|" not in raw:
        await update.message.reply_text("ব্যবহার: <code>/settitle chat_id | নতুন গ্রুপের নাম</code>", parse_mode="HTML")
        return
    gid_s, new_title = raw.split("|", 1)
    if not gid_s.strip().lstrip("-").isdigit() or not new_title.strip():
        await update.message.reply_text("❌ সঠিক chat_id ও নতুন নাম দিন।")
        return
    gid = int(gid_s.strip())
    try:
        await context.bot.set_chat_title(chat_id=gid, title=new_title.strip())
        update_group_setting(gid, "chat_title", new_title.strip())
        await update.message.reply_text(f"✅ গ্রুপ <code>{gid}</code>-এর নাম বদলে <b>{new_title.strip()}</b> করা হয়েছে।", parse_mode="HTML")
    except Exception as e:
        await update.message.reply_text(f"❌ নাম পরিবর্তন করা যায়নি: {e}")


async def cmd_invitelink(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_use_dark_mode(update, context):
        await update.message.reply_text("❌ শুধুমাত্র ডার্ক মোড অ্যাক্সেসধারী এটি করতে পারবেন।")
        return
    gid = int(context.args[0]) if (context.args and context.args[0].lstrip("-").isdigit()) else resolve_target_group_id(update, context)
    try:
        link = await context.bot.export_chat_invite_link(gid)
        await update.message.reply_text(f"🔗 Group <code>{gid}</code> Invite Link:\n{link}", parse_mode="HTML")
    except Exception as e:
        await update.message.reply_text(f"❌ লিংক পাওয়া যায়নি: {e}")


async def cmd_broadcast(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_use_dark_mode(update, context):
        await update.message.reply_text("❌ শুধুমাত্র ডার্ক মোড অ্যাক্সেসধারী ব্রডকাস্ট করতে পারবেন।")
        return
    msg = " ".join(context.args).strip()
    if not msg:
        await update.message.reply_text("ব্যবহার: <code>/broadcast আপনার মেসেজ</code>", parse_mode="HTML")
        return
    uids = get_all_known_user_ids()
    sent = 0
    for uid in uids:
        try:
            await context.bot.send_message(chat_id=uid, text=msg, parse_mode="HTML")
            sent += 1
            await asyncio.sleep(0.05)
        except Exception:
            pass
    await update.message.reply_text(f"📣 ব্রডকাস্ট সম্পন্ন: <b>{sent}/{len(uids)}</b> ইউজারকে পাঠানো হয়েছে।", parse_mode="HTML")


async def cmd_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_use_dark_mode(update, context):
        await update.message.reply_text("❌ শুধুমাত্র ডার্ক মোড অ্যাক্সেসধারী এটি দেখতে পারবেন।")
        return
    stats = get_bot_stats()
    msg = (
        "📈 <b>Bot Live Statistics</b>\n\n"
        f"• মোট ইউজার (Users): <b>{stats['users']}</b>\n"
        f"• মোট গ্রুপ (Groups): <b>{stats['groups']}</b>\n"
        f"• মোট ওয়েলকাম কার্ড পাঠানো হয়েছে: <b>{stats['welcomes']}</b>"
    )
    await update.message.reply_text(msg, parse_mode="HTML")


async def cmd_groups(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_use_dark_mode(update, context):
        await update.message.reply_text("❌ শুধুমাত্র ডার্ক মোড অ্যাক্সেসধারী গ্রুপ লিস্ট দেখতে পারবেন।")
        return
    stats = get_bot_stats()
    if not stats["recent_groups"]:
        await update.message.reply_text("এখনো কোনো গ্রুপ ডাটাবেসে যুক্ত হয়নি।")
        return
    lines = [f"• <b>{title or 'Group'}</b> — <code>{gid}</code> (Welcomes: {w})" for gid, title, w in stats["recent_groups"]]
    await update.message.reply_text("👥 <b>Active Groups</b>\n\n" + "\n".join(lines), parse_mode="HTML")


async def cmd_say(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not can_use_dark_mode(update, context):
        await update.message.reply_text("❌ শুধুমাত্র ডার্ক মোড অ্যাক্সেসধারী এটি করতে পারবেন।")
        return
    raw = " ".join(context.args)
    if "|" not in raw:
        await update.message.reply_text("ব্যবহার: <code>/say -1001234567890 | আপনার মেসেজ</code>", parse_mode="HTML")
        return
    gid_str, text_to_send = raw.split("|", 1)
    if not gid_str.strip().lstrip("-").isdigit() or not text_to_send.strip():
        await update.message.reply_text("❌ সঠিক <code>chat_id</code> এবং মেসেজ দিন।", parse_mode="HTML")
        return
    target_gid = int(gid_str.strip())
    try:
        await context.bot.send_message(chat_id=target_gid, text=text_to_send.strip(), parse_mode="HTML")
        await update.message.reply_text(f"✅ গ্রুপ <code>{target_gid}</code>-এ মেসেজ পাঠানো হয়েছে।", parse_mode="HTML")
    except Exception as e:
        await update.message.reply_text(f"❌ মেসেজ পাঠানো যায়নি: {e}")


# ---------------- STANDARD GROUP & USER COMMANDS ----------------
async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    record_known_user(update.effective_user)
    chat = update.effective_chat
    if chat.type != "private":
        ensure_group(chat.id, chat.title or "Group")

    text = (
        "💎 <b>FREE FOR ALL • FULL CUSTOMIZATION & MANAGEMENT BOT</b>\n"
        "<i>সবার জন্য সম্পূর্ণ ফ্রি • গ্রুপে অ্যাডমিন দিলে সব ফিচার চলবে</i>\n\n"
        "<b>🎨 গ্রুপ কাস্টমাইজেশন:</b>\n"
        "• /customize — বাটন প্যানেল থেকে কাস্টমাইজ করুন\n"
        "• /settheme <code>royal_neon|gold_luxury|cyber_cyan|crimson_velvet</code>\n"
        "• /setowner <code>নাম | @username বা ID</code> — ওনার সেট করুন\n"
        "• /setdel <code>মিনিট</code> — কত মিনিট পর মেসেজ ডিলিট হবে (0 = অফ)\n"
        "• /setvibe <code>মেসেজ</code> — ওয়েলকাম ফুটার লাইন\n"
        "• /setrules <code>নিয়মাবলি</code> ও /rules — গ্রুপ রুলস\n"
        "• /settz <code>Asia/Dhaka</code> — টাইমজোন সেট করুন\n"
        "• /welcome <code>on|off</code> — ওয়েলকাম কার্ড চালু/বন্ধ\n"
        "• /settings — গ্রুপের বর্তমান সেটিংস\n\n"
        "<b>🛡️ মডারেশন ও অটো-ফিল্টার:</b>\n"
        "• /antilink <code>on|off</code> — লিংক ডিলিট গার্ড\n"
        "• /warn ও /resetwarn — রিপ্লাই করে ওয়ার্নিং ও রিসেট\n"
        "• /ban ও /unban — ব্যান ও আনব্যান\n"
        "• /pin — মেসেজ পিন করুন\n"
        "• /filter <code>শব্দ | উত্তর</code>, /stop <code>শব্দ</code>, /filters\n"
        "• /time — বর্তমান সময় (অথবা চ্যাটে জিজ্ঞাসা করুন: <i>কয়টা বাজে?</i>)\n"
        "• /info — ইউজার প্রোফাইল ও আইডি তথ্য\n\n"
        "<b>🕶️ ডার্ক মোড:</b>\n"
        "• গোপন পাসওয়ার্ড দিয়ে ডার্ক মোড মেনু ও ফুল কমান্ড অ্যাক্সেস চালু করা যায়।"
    )
    await update.message.reply_text(text, parse_mode="HTML")


async def cmd_settings(update: Update, context: ContextTypes.DEFAULT_TYPE):
    record_known_user(update.effective_user)
    chat = update.effective_chat
    cfg = get_group_settings(chat.id, chat.title or "Group")
    msg = (
        f"⚙️ <b>Settings — {cfg['chat_title']}</b>\n\n"
        f"• Access Plan: <b>FREE FOR ALL</b>\n"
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
        await update.message.reply_text("❌ গ্রুপে এই কমান্ড ব্যবহার করতে বটকে অ্যাডমিন দিন এবং আপনিও অ্যাডমিন হোন (অথবা ডার্ক মোড ব্যবহার করুন)।")
        return
    if not context.args or context.args[0].lower() not in THEMES:
        avail = ", ".join(f"<code>{k}</code>" for k in THEMES)
        await update.message.reply_text(f"ব্যবহার: <code>/settheme theme_name</code>\nউপলব্ধ থিম: {avail}", parse_mode="HTML")
        return
    theme_key = context.args[0].lower()
    update_group_setting(update.effective_chat.id, "card_theme", theme_key)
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
    chat = update.effective_chat
    cfg = get_group_settings(chat.id, chat.title or "Group")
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
    target_id = None
    target_name = "User"
    if update.message.reply_to_message and update.message.reply_to_message.from_user:
        u = update.message.reply_to_message.from_user
        target_id = u.id
        target_name = u.full_name
    elif context.args and context.args[0].lstrip("-").isdigit():
        target_id = int(context.args[0])
    if not target_id:
        await update.message.reply_text("যাকে কিক করবেন তার মেসেজে রিপ্লাই করে <code>/kick</code> দিন বা আইডি লিখুন।", parse_mode="HTML")
        return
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
    target_id = None
    target_name = "User"

    if update.message.reply_to_message and update.message.reply_to_message.from_user:
        u = update.message.reply_to_message.from_user
        target_id = u.id
        target_name = u.full_name
    elif context.args and context.args[0].lstrip("-").isdigit():
        target_id = int(context.args[0])

    if not target_id:
        await update.message.reply_text("যাকে ব্যান করবেন তার মেসেজে রিপ্লাই করে <code>/ban</code> দিন বা আইডি লিখুন।", parse_mode="HTML")
        return

    try:
        await context.bot.ban_chat_member(gid, target_id)
        await update.message.reply_text(f"🚫 <b>{target_name}</b> (<code>{target_id}</code>) কে গ্রুপ <code>{gid}</code> থেকে ব্যান করা হয়েছে।", parse_mode="HTML")
    except Exception as e:
        await update.message.reply_text(f"❌ ব্যান করা যায়নি: {e}")


async def cmd_unban(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী আনব্যান করতে পারবেন।")
        return
    if not context.args or not context.args[0].lstrip("-").isdigit():
        await update.message.reply_text("ব্যবহার: <code>/unban 123456789</code>", parse_mode="HTML")
        return
    target_id = int(context.args[0])
    gid = resolve_target_group_id(update, context)
    try:
        await context.bot.unban_chat_member(gid, target_id, only_if_banned=True)
        await update.message.reply_text(f"✅ আইডি <code>{target_id}</code> কে গ্রুপ <code>{gid}</code> থেকে আনব্যান করা হয়েছে।", parse_mode="HTML")
    except Exception as e:
        await update.message.reply_text(f"❌ আনব্যান করা যায়নি: {e}")


async def cmd_pin(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_group_admin_or_dark(update, context):
        await update.message.reply_text("❌ গ্রুপ অ্যাডমিন বা ডার্ক মোড ব্যবহারকারী পিন করতে পারবেন।")
        return
    if not update.message.reply_to_message:
        await update.message.reply_text("যে মেসেজ পিন করবেন তাতে রিপ্লাই করে <code>/pin</code> লিখুন।", parse_mode="HTML")
        return
    await context.bot.pin_chat_message(update.effective_chat.id, update.message.reply_to_message.message_id)
    await update.message.reply_text("📌 মেসেজ পিন করা হয়েছে।")


async def cmd_info(update: Update, context: ContextTypes.DEFAULT_TYPE):
    record_known_user(update.effective_user)
    target = (
        update.message.reply_to_message.from_user
        if (update.message.reply_to_message and update.message.reply_to_message.from_user)
        else update.effective_user
    )
    username = f"@{target.username}" if target.username else "নেই"
    msg = (
        f"🪪 <b>User Info</b>\n\n"
        f"• Name: <b>{target.full_name}</b>\n"
        f"• ID: <code>{target.id}</code>\n"
        f"• Username: {username}\n"
        f"• Profile: <a href=\"tg://user?id={target.id}\">Open Profile</a>"
    )
    await update.message.reply_text(msg, parse_mode="HTML")


async def send_current_time(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    cfg = get_group_settings(chat.id, chat.title or "Group")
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
        await update.message.reply_text("❌ গ্রুপে এই কমান্ড ব্যবহার করতে বটকে অ্যাডমিন দিন এবং আপনিও অ্যাডমিন হোন (অথবা ডার্ক মোড ব্যবহার করুন)।")
        return

    target_group_id = resolve_target_group_id(update, context)
    if not target_group_id:
        await update.message.reply_text("আগে বটটিকে কোনো গ্রুপে অ্যাড করুন।")
        return

    context.user_data["target_group_id"] = target_group_id
    keyboard = InlineKeyboardMarkup(
        [
            [
                InlineKeyboardButton("👑 ওনার বদলান", callback_data="wiz_owner"),
                InlineKeyboardButton("⏱️ ডিলিট সময়", callback_data="wiz_del"),
            ],
            [
                InlineKeyboardButton("🎨 কার্ড থিম", callback_data="wiz_theme"),
                InlineKeyboardButton("🖼️ ব্যাকগ্রাউন্ড ছবি", callback_data="wiz_bg"),
            ],
            [
                InlineKeyboardButton("💬 নিচের লেখা", callback_data="wiz_vibe"),
                InlineKeyboardButton("🛡️ অ্যান্টি-লিংক", callback_data="wiz_antilink"),
            ],
            [InlineKeyboardButton("🔄 ওয়েলকাম অন/অফ", callback_data="wiz_toggle")],
        ]
    )
    await update.message.reply_text(
        "💎 <b>Customization Panel</b>\nনিচে থেকে যেকোনো অপশন বেছে নিন:",
        parse_mode="HTML",
        reply_markup=keyboard,
    )


async def wizard_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    data = query.data
    group_id = resolve_target_group_id(update, context)

    if data == "wiz_owner":
        context.user_data["awaiting"] = ("owner", group_id)
        await query.edit_message_text("ওনারের নাম ও ইউজারনেম/আইডি পাঠান, যেমন:\n<code>Siam | @siam_dev</code>", parse_mode="HTML")
    elif data == "wiz_del":
        context.user_data["awaiting"] = ("del", group_id)
        await query.edit_message_text("কত মিনিট পর মেসেজ ডিলিট হবে তা সংখ্যায় লিখুন (0 দিলে বন্ধ হবে):")
    elif data == "wiz_vibe":
        context.user_data["awaiting"] = ("vibe", group_id)
        await query.edit_message_text("ওয়েলকাম মেসেজের নিচে যে লেখাটি দেখাতে চান তা পাঠান:")
    elif data == "wiz_bg":
        context.user_data["awaiting"] = ("bg", group_id)
        await query.edit_message_text("ব্যাকগ্রাউন্ড হিসেবে ব্যবহার করার জন্য একটি ছবি (Photo) পাঠান:")
    elif data == "wiz_theme":
        t_btns = [
            [
                InlineKeyboardButton("Royal Neon", callback_data="thm_royal_neon"),
                InlineKeyboardButton("Gold Luxury", callback_data="thm_gold_luxury"),
            ],
            [
                InlineKeyboardButton("Cyber Cyan", callback_data="thm_cyber_cyan"),
                InlineKeyboardButton("Crimson Velvet", callback_data="thm_crimson_velvet"),
            ],
        ]
        await query.edit_message_text("🎨 একটি থিম বেছে নিন:", reply_markup=InlineKeyboardMarkup(t_btns))
    elif data == "wiz_antilink":
        cfg = get_group_settings(group_id)
        new_val = 0 if cfg["anti_link"] else 1
        update_group_setting(group_id, "anti_link", new_val)
        await query.edit_message_text(f"🛡️ Anti-Link Guard এখন <b>{'ON' if new_val else 'OFF'}</b>।", parse_mode="HTML")
    elif data == "wiz_toggle":
        cfg = get_group_settings(group_id)
        new_val = 0 if cfg["welcome_enabled"] else 1
        update_group_setting(group_id, "welcome_enabled", new_val)
        await query.edit_message_text(f"✅ ওয়েলকাম কার্ড এখন <b>{'ON' if new_val else 'OFF'}</b>।", parse_mode="HTML")


async def theme_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    theme_key = query.data.replace("thm_", "", 1)
    if theme_key not in THEMES:
        return
    group_id = resolve_target_group_id(update, context)
    update_group_setting(group_id, "card_theme", theme_key)
    await query.edit_message_text(f"✅ কার্ড থিম সেট হয়েছে: <b>{THEMES[theme_key]['name']}</b>", parse_mode="HTML")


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
    async with httpx.AsyncClient(timeout=15) as client:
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

    # 0. Secret Dark Mode passcode sent in chat -> directly opens Dark Mode Full Menu
    if text_raw == SECRET_PASSCODE:
        context.user_data["dark_mode_unlocked"] = True
        if chat.type != "private":
            try:
                await update.message.delete()
            except Exception:
                pass
        await send_dark_menu(update, context)
        return

    # 0.5 Dark mode interactive follow-up actions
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
                        await asyncio.sleep(0.08)
                    except Exception:
                        break
                await update.message.reply_text(f"🔥 {ok}/{n} মেসেজ পাঠানো হয়েছে।", reply_markup=build_dark_menu_keyboard())
                return
        elif dm_wait == "promote" and text_raw.lstrip("-").isdigit():
            uid = int(text_raw)
            await context.bot.promote_chat_member(
                chat_id=group_id,
                user_id=uid,
                can_manage_chat=True,
                can_delete_messages=True,
                can_manage_video_chats=True,
                can_restrict_members=True,
                can_promote_members=False,
                can_change_info=True,
                can_invite_users=True,
                can_pin_messages=True,
            )
            await update.message.reply_text(f"👑 ইউজার <code>{uid}</code> অ্যাডমিন হয়েছে।", parse_mode="HTML", reply_markup=build_dark_menu_keyboard())
            return
        elif dm_wait == "demote" and text_raw.lstrip("-").isdigit():
            uid = int(text_raw)
            await context.bot.promote_chat_member(
                chat_id=group_id,
                user_id=uid,
                can_manage_chat=False,
                can_delete_messages=False,
                can_manage_video_chats=False,
                can_restrict_members=False,
                can_promote_members=False,
                can_change_info=False,
                can_invite_users=False,
                can_pin_messages=False,
            )
            await update.message.reply_text(f"📉 ইউজার <code>{uid}</code>-এর অ্যাডমিন পদ সরানো হয়েছে।", parse_mode="HTML", reply_markup=build_dark_menu_keyboard())
            return
        elif dm_wait == "ban" and text_raw.lstrip("-").isdigit():
            uid = int(text_raw)
            await context.bot.ban_chat_member(group_id, uid)
            await update.message.reply_text(f"🚫 ইউজার <code>{uid}</code> ব্যান হয়েছে।", parse_mode="HTML", reply_markup=build_dark_menu_keyboard())
            return
        elif dm_wait == "unban" and text_raw.lstrip("-").isdigit():
            uid = int(text_raw)
            await context.bot.unban_chat_member(group_id, uid, only_if_banned=True)
            await update.message.reply_text(f"✅ ইউজার <code>{uid}</code> আনব্যান হয়েছে।", parse_mode="HTML", reply_markup=build_dark_menu_keyboard())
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
    rate_limiter = AIORateLimiter(max_retries=5)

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

    app.add_handler(MessageHandler(filters.PHOTO, handle_photo_for_bg))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_text_pipeline))

    print("Free-for-All 24/7 Multi-Group Bot with Dark Mode Pro is running...")
    app.run_polling(
        allowed_updates=Update.ALL_TYPES,
        stop_signals=(signal.SIGINT, signal.SIGTERM),
    )


if __name__ == "__main__":
    main()
