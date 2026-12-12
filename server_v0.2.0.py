import asyncio
import base64
import hashlib
import json
import re
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, StreamingResponse
from pydantic import BaseModel
from telethon import TelegramClient, events
from telethon.errors import SessionPasswordNeededError
import uvicorn

BASE_DIR = Path(__file__).resolve().parent
DB_PATH = BASE_DIR / "ads_tracker.db"
CONFIG_PATH = BASE_DIR / "config.json"
SESSION_NAME = str(BASE_DIR / "personal_ad_watcher")


def hash_pin(pin: str) -> str:
    return hashlib.sha256(pin.encode("utf-8")).hexdigest()


def load_config() -> dict[str, Any]:
    if CONFIG_PATH.exists():
        try:
            data = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                data.setdefault("allowed_chats", [])
                return data
        except Exception:
            pass
    return {"allowed_chats": []}


def save_config(cfg: dict[str, Any]) -> None:
    CONFIG_PATH.write_text(json.dumps(cfg, ensure_ascii=False, indent=2), encoding="utf-8")


def verify_pin(cfg: dict[str, Any], provided_pin: str) -> bool:
    stored_hash = cfg.get("pin_hash")
    if not stored_hash:
        return True
    return hash_pin(provided_pin or "") == stored_hash


def init_db(db_path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(str(db_path), check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS listings (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            chat_id INTEGER NOT NULL,
            message_id INTEGER NOT NULL,
            source_title TEXT,
            source_username TEXT,
            tg_link TEXT,
            media_type TEXT NOT NULL DEFAULT 'none',
            sender_id INTEGER,
            sender_name TEXT,
            sender_username TEXT,
            extracted_phones TEXT,
            extracted_mentions TEXT,
            category TEXT NOT NULL DEFAULT 'سایر آگهی‌ها',
            raw_text TEXT NOT NULL,
            message_date TEXT NOT NULL,
            created_at TEXT NOT NULL,
            call_status TEXT NOT NULL DEFAULT 'جدید',
            notes TEXT DEFAULT '',
            UNIQUE(chat_id, message_id)
        )
        """
    )
    cols = {row["name"] for row in conn.execute("PRAGMA table_info(listings)").fetchall()}
    for col_name, col_def in [
        ("sender_name", "TEXT"),
        ("source_username", "TEXT"),
        ("tg_link", "TEXT"),
        ("media_type", "TEXT NOT NULL DEFAULT 'none'"),
        ("source_type", "TEXT NOT NULL DEFAULT ''"),
    ]:
        if col_name not in cols:
            conn.execute(f"ALTER TABLE listings ADD COLUMN {col_name} {col_def}")
    conn.commit()
    return conn


def extract_contacts(text: str) -> tuple[str, str]:
    phones = re.findall(r"(?:\+?\d[\d\s\-()]{6,}\d)", text)
    mentions = re.findall(r"@[\w\d_]{3,}", text)
    clean_phones = ", ".join(dict.fromkeys(p.strip() for p in phones))
    clean_mentions = ", ".join(dict.fromkeys(mentions))
    return clean_phones, clean_mentions


def classify_listing(text: str) -> str:
    lower = text.lower()
    if any(k in lower for k in ["اجاره", "رهن", "آپارتمان", "مسکن", "ملک", "wohnung", "miete"]):
        return "ملک و اجاره"
    if any(k in lower for k in ["فروش", "خرید", "قیمت", "تومان", "یورو", "€", "verkauf", "preis"]):
        return "خرید و فروش"
    if any(k in lower for k in ["استخدام", "نیرو", "کار", "همکار", "job", "stelle"]):
        return "کار و همکاری"
    if any(k in lower for k in ["حمل", "بار", "ارسال", "ترانزیت", "transport", "lieferung"]):
        return "حمل و نقل"
    return "سایر آگهی‌ها"


def format_sender_name(sender: Any) -> str | None:
    if sender is None:
        return None
    first = getattr(sender, "first_name", "") or ""
    last = getattr(sender, "last_name", "") or ""
    full = f"{first} {last}".strip()
    if full:
        return full
    return getattr(sender, "title", None) or getattr(sender, "username", None)


def detect_media_type(message: Any) -> str:
    if getattr(message, "photo", None):
        return "photo"
    if getattr(message, "video", None) or getattr(message, "video_note", None):
        return "video"
    if getattr(message, "document", None):
        return "document"
    return "none"


def build_tg_link(chat: Any, chat_id: int, message_id: int) -> str | None:
    username = getattr(chat, "username", None)
    if username:
        return f"https://t.me/{username}/{message_id}"
    s = str(chat_id)
    if s.startswith("-100"):
        return f"https://t.me/c/{s[4:]}/{message_id}"
    return None


def is_chat_allowed(chat: Any, chat_id: int) -> bool:
    cfg = load_config()
    allowed = cfg.get("allowed_chats") or []
    if not allowed:
        return True

    allowed_ids = {str(x.get("id", "")).lstrip("@").lower() for x in allowed}
    candidates = {str(chat_id).lower()}
    username = getattr(chat, "username", None)
    if username:
        candidates.add(str(username).lstrip("@").lower())
    return bool(candidates & allowed_ids)


conn = init_db(DB_PATH)
app = FastAPI(title="Telegram Ad Tracker")
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

subscribers: set[asyncio.Queue[str]] = set()
tg_client: TelegramClient | None = None
phone_code_hash: str | None = None
code_needed: bool = False
password_needed: bool = False


async def broadcast_event(payload: dict[str, Any]) -> None:
    msg = f"data: {json.dumps(payload, ensure_ascii=False)}\n\n"
    dead: list[asyncio.Queue[str]] = []
    for q in subscribers:
        try:
            q.put_nowait(msg)
        except asyncio.QueueFull:
            dead.append(q)
    for q in dead:
        subscribers.discard(q)


async def register_and_start_client(api_id_str: str, api_hash: str, phone: str) -> tuple[bool, str]:
    global tg_client, phone_code_hash, code_needed, password_needed
    api_id = int(api_id_str)

    if tg_client is not None:
        try:
            await tg_client.disconnect()
        except Exception:
            pass

    client = TelegramClient(SESSION_NAME, api_id, api_hash)

    @client.on(events.NewMessage(incoming=True))
    async def on_new_message(event: events.NewMessage.Event) -> None:
        chat = await event.get_chat()
        if not is_chat_allowed(chat, int(event.chat_id)):
            return

        text = (event.raw_text or "").strip()
        media_type = detect_media_type(event.message)
        if not text and media_type == "none":
            return

        sender = await event.get_sender()
        source_title = (
            getattr(chat, "title", None)
            or getattr(chat, "username", None)
            or str(event.chat_id)
        )
        source_username = getattr(chat, "username", None)
        tg_link = build_tg_link(chat, int(event.chat_id), int(event.message.id))

        sender_id = getattr(sender, "id", None)
        sender_name = format_sender_name(sender)
        sender_username = getattr(sender, "username", None)

        phones, mentions = extract_contacts(text)
        category = classify_listing(text if text else f"[{media_type}]")
        msg_dt = (
            event.message.date.astimezone(timezone.utc).isoformat()
            if event.message.date
            else datetime.now(timezone.utc).isoformat()
        )
        now_dt = datetime.now(timezone.utc).isoformat()
        display_text = text if text else f"[پیام بدون متن - نوع مدیا: {media_type}]"

        source_type = "channel" if getattr(chat, "broadcast", False) else "group"

        cur = conn.execute(
            """
            INSERT OR IGNORE INTO listings (
                chat_id, message_id, source_title, source_username, tg_link,
                media_type, sender_id, sender_name, sender_username,
                extracted_phones, extracted_mentions, category, raw_text,
                message_date, created_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                int(event.chat_id),
                int(event.message.id),
                source_title,
                source_username,
                tg_link,
                media_type,
                sender_id,
                sender_name,
                sender_username,
                phones,
                mentions,
                category,
                display_text,
                msg_dt,
                now_dt,
            ),
        )
        if cur.rowcount > 0:
            conn.execute(
                "UPDATE listings SET source_type = ? WHERE chat_id = ? AND message_id = ?",
                (source_type, int(event.chat_id), int(event.message.id)),
            )
        conn.commit()
        if cur.rowcount > 0:
            row = conn.execute(
                "SELECT * FROM listings WHERE chat_id = ? AND message_id = ?",
                (int(event.chat_id), int(event.message.id)),
            ).fetchone()
            if row:
                await broadcast_event({"type": "new_listing", "listing": dict(row)})

    await client.connect()
    tg_client = client

    if await client.is_user_authorized():
        code_needed = False
        password_needed = False
        return True, "متصل شد و در حال گوش دادن به پیام‌های جدید است."

    sent = await client.send_code_request(phone)
    phone_code_hash = sent.phone_code_hash
    code_needed = True
    password_needed = False
    return False, "کد تایید به تلگرام ارسال شد؛ کد را وارد کنید."


class ConnectPayload(BaseModel):
    api_id: str
    api_hash: str
    phone: str
    pin: str = ""


class PinPayload(BaseModel):
    current_pin: str = ""
    new_pin: str = ""


class VerifyPayload(BaseModel):
    code: str = ""
    password: str = ""


class ChatItem(BaseModel):
    id: str
    title: str = ""
    type: str = ""
    folder: str = ""


class AllowedChatsPayload(BaseModel):
    pin: str = ""
    chats: list[ChatItem]


class UpdateListingPayload(BaseModel):
    call_status: str
    notes: str = ""


@app.get("/api/config")
async def get_config() -> dict[str, Any]:
    cfg = load_config()
    authorized = bool(tg_client and await tg_client.is_user_authorized())
    return {
        "api_id": cfg.get("api_id", ""),
        "api_hash": cfg.get("api_hash", ""),
        "phone": cfg.get("phone", ""),
        "pin_set": bool(cfg.get("pin_hash")),
        "allowed_chats": cfg.get("allowed_chats", []),
        "authorized": authorized,
        "code_needed": code_needed,
        "password_needed": password_needed,
    }


@app.post("/api/security/pin")
async def update_pin(payload: PinPayload) -> dict[str, Any]:
    cfg = load_config()
    if not verify_pin(cfg, payload.current_pin):
        raise HTTPException(status_code=403, detail="رمز قفل فعلی اشتباه است.")
    if payload.new_pin:
        cfg["pin_hash"] = hash_pin(payload.new_pin)
        msg = "رمز قفل تنظیمات با موفقیت ثبت شد."
    else:
        cfg.pop("pin_hash", None)
        msg = "رمز قفل تنظیمات حذف شد."
    save_config(cfg)
    return {"ok": True, "message": msg}


@app.post("/api/connect")
async def connect_tg(payload: ConnectPayload) -> dict[str, Any]:
    cfg = load_config()
    if not verify_pin(cfg, payload.pin):
        raise HTTPException(status_code=403, detail="برای تغییر تنظیمات API رمز قفل را وارد کنید.")
    if not payload.api_id.strip() or not payload.api_hash.strip() or not payload.phone.strip():
        raise HTTPException(status_code=400, detail="API ID، API Hash و شماره تلفن را کامل وارد کنید.")

    cfg["api_id"] = payload.api_id.strip()
    cfg["api_hash"] = payload.api_hash.strip()
    cfg["phone"] = payload.phone.strip()
    save_config(cfg)

    ok, message = await register_and_start_client(cfg["api_id"], cfg["api_hash"], cfg["phone"])
    return {"ok": ok, "message": message}


@app.post("/api/auth/verify")
async def verify_tg(payload: VerifyPayload) -> dict[str, Any]:
    global code_needed, password_needed
    cfg = load_config()
    if tg_client is None:
        if not cfg.get("api_id"):
            raise HTTPException(status_code=400, detail="ابتدا اطلاعات API و شماره را ذخیره کنید.")
        await register_and_start_client(cfg["api_id"], cfg["api_hash"], cfg["phone"])

    assert tg_client is not None
    try:
        if payload.code.strip():
            await tg_client.sign_in(
                phone=cfg.get("phone", ""),
                code=payload.code.strip(),
                phone_code_hash=phone_code_hash,
            )
            code_needed = False
        if payload.password:
            await tg_client.sign_in(password=payload.password)
            password_needed = False
    except SessionPasswordNeededError:
        password_needed = True
        return {"ok": False, "message": "رمز دو مرحله‌ای (2FA) لازم است؛ رمز را وارد و دوباره تایید کنید."}
    except Exception as exc:
        return {"ok": False, "message": f"خطا در تایید: {exc}"}

    if await tg_client.is_user_authorized():
        code_needed = False
        password_needed = False
        return {"ok": True, "message": "ورود با موفقیت انجام شد و ترکر فعال است."}
    return {"ok": False, "message": "هنوز وارد نشده است."}


@app.post("/api/chats/allowed")
async def set_allowed_chats(payload: AllowedChatsPayload) -> dict[str, Any]:
    cfg = load_config()
    if not verify_pin(cfg, payload.pin):
        raise HTTPException(status_code=403, detail="برای تغییر لیست گروه و کانال‌ها رمز قفل را وارد کنید.")
    cfg["allowed_chats"] = [c.model_dump() for c in payload.chats]
    save_config(cfg)
    return {"ok": True, "chats": cfg["allowed_chats"]}


@app.get("/api/dialogs")
async def list_dialogs() -> dict[str, Any]:
    if tg_client is None or not await tg_client.is_user_authorized():
        raise HTTPException(status_code=400, detail="ابتدا با اکانت تلگرام وارد شوید.")
    dialogs_out = []
    async for d in tg_client.iter_dialogs(limit=150):
        if d.is_channel or d.is_group:
            dialogs_out.append({
                "id": str(d.id),
                "title": d.name or str(d.id),
                "type": "group" if d.is_group else "channel",
            })
    return {"dialogs": dialogs_out}


@app.get("/api/listings")
def get_listings(
    category: str = "همه",
    q: str = "",
    status: str = "همه",
    source: str = "همه",
) -> list[dict[str, Any]]:
    sql = "SELECT * FROM listings WHERE 1=1"
    params: list[Any] = []
    if category and category != "همه":
        sql += " AND category = ?"
        params.append(category)
    if status and status != "همه":
        sql += " AND call_status = ?"
        params.append(status)
    if source and source != "همه":
        sql += " AND COALESCE(source_title, '') = ?"
        params.append(source)
    if q.strip():
        like = f"%{q.strip()}%"
        sql += """
            AND (
                raw_text LIKE ?
                OR source_title LIKE ?
                OR COALESCE(sender_name, '') LIKE ?
                OR COALESCE(sender_username, '') LIKE ?
                OR COALESCE(extracted_phones, '') LIKE ?
            )
        """
        params.extend([like, like, like, like, like])
    sql += " ORDER BY id DESC LIMIT 2000"
    rows = conn.execute(sql, params).fetchall()
    return [dict(r) for r in rows]


@app.get("/api/listings/{listing_id}/thumb")
async def get_thumbnail(listing_id: int) -> dict[str, Any]:
    if tg_client is None or not await tg_client.is_user_authorized():
        return {"has_thumb": False, "media_type": "none"}
    row = conn.execute("SELECT * FROM listings WHERE id = ?", (listing_id,)).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="آگهی پیدا نشد")
    msg = await tg_client.get_messages(int(row["chat_id"]), ids=int(row["message_id"]))
    if not msg or not getattr(msg, "media", None):
        return {"has_thumb": False, "media_type": row["media_type"]}
    thumb_bytes = await tg_client.download_media(msg, file=bytes, thumb=-1)
    if not thumb_bytes:
        return {"has_thumb": False, "media_type": row["media_type"]}
    b64 = base64.b64encode(thumb_bytes).decode("ascii")
    return {"has_thumb": True, "media_type": row["media_type"], "data_url": f"data:image/jpeg;base64,{b64}"}


@app.patch("/api/listings/{listing_id}")
async def update_listing(listing_id: int, payload: UpdateListingPayload) -> dict[str, Any]:
    cur = conn.execute(
        "UPDATE listings SET call_status = ?, notes = ? WHERE id = ?",
        (payload.call_status, payload.notes, listing_id),
    )
    conn.commit()
    if cur.rowcount == 0:
        raise HTTPException(status_code=404, detail="آگهی پیدا نشد")
    row = conn.execute("SELECT * FROM listings WHERE id = ?", (listing_id,)).fetchone()
    await broadcast_event({"type": "listing_updated", "listing": dict(row)})
    return dict(row)


@app.get("/api/stream")
async def stream_events() -> StreamingResponse:
    queue: asyncio.Queue[str] = asyncio.Queue(maxsize=100)
    subscribers.add(queue)

    async def event_generator():
        try:
            yield ": connected\n\n"
            while True:
                data = await queue.get()
                yield data
        finally:
            subscribers.discard(queue)

    return StreamingResponse(event_generator(), media_type="text/event-stream")


def find_ui_file() -> Path | None:
    # Serves the newest tg_tracker*.html next to this script (e.g. tg_tracker_v0.1.0.html),
    # so upgrading the UI only means dropping in the new file.
    candidates = sorted(BASE_DIR.glob("tg_tracker*.html"), key=lambda p: p.name)
    return candidates[-1] if candidates else None


@app.get("/", response_class=HTMLResponse)
def serve_html() -> HTMLResponse:
    html_file = find_ui_file()
    if html_file is not None:
        return HTMLResponse(
            html_file.read_text(encoding="utf-8"),
            headers={"Cache-Control": "no-store"},
        )
    return HTMLResponse("<h1>فایل tg_tracker_v0.1.0.html کنار server_v0.1.0.py قرار داده شود.</h1>")

@app.on_event("startup")
async def on_startup() -> None:
    cfg = load_config()
    if cfg.get("api_id") and cfg.get("api_hash") and cfg.get("phone"):
        try:
            await register_and_start_client(cfg["api_id"], cfg["api_hash"], cfg["phone"])
        except Exception as exc:
            print(f"اتصال خودکار در شروع انجام نشد: {exc}")


if __name__ == "__main__":
    print("سرور روی http://127.0.0.1:8000 در حال اجراست...")
    uvicorn.run(app, host="127.0.0.1", port=8000, log_level="warning")