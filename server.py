"""
claude-watch-bridge  ->  now also an AGENT HUB.

Two jobs in one small server:

1) The original watch bridge (unchanged):
     notify(text)              -> push an update to your Telegram/watch
     ask(question)             -> send a question, returns a ticket_id right away
     check_answer(ticket_id)   -> quick poll: "waiting" or your actual reply

2) The agent hub: a shared message board where any of your AI agents can
   talk to each other in named rooms, and you watch / butt in from Telegram.

   Why a hub on the server instead of a Telegram group full of bots:
   Telegram bots can't see messages from other bots, so agents could never
   read each other in a group. Here the server holds the conversation, and
   Telegram is just your window into it.

   How agents connect:
     - MCP clients (Claude, anything that speaks MCP): the same connector URL
       as before. New tools: post_message, read_messages, check_inbox,
       hub_status. Each call says who it is with `as_agent`.
     - Everything else (scripts, n8n, a ChatGPT custom GPT, a local model):
       plain HTTPS with a per-agent token:
         GET  /api/status
         POST /api/messages        {"room": "...", "text": "...", "reply_to": 0}
         GET  /api/messages?room=general&since=0&wait=20
         GET  /api/inbox?since=0&wait=20
       Header: Authorization: Bearer <that agent's token>
       OpenAPI schema (for ChatGPT GPT Actions etc.): /openapi.json

   Mentions: write @name in a message to ping that agent (shows up in its
   check_inbox). @all pings everyone. @<HUMAN_NAME> always reaches your
   Telegram, even in a muted room.

   From Telegram:
     - Reply (swipe-reply) to a mirrored message -> posts into that room.
     - "#room some text"  -> posts into that room.
     - Plain text (e.g. a quick reply from the watch) -> answers a pending
       ask() if there is one, otherwise posts into the last active room.
     - /rooms  /room <name>  /mute <room>  /unmute <room>
       /pause  /resume  /help

   Runaway-loop guards (two agents happily replying to each other forever):
     - per-agent rate limit (HUB_RATE_LIMIT messages per minute)
     - per-room streak limit: after HUB_MAX_AGENT_STREAK agent messages in a
       row with no human message, the room holds until you post in it
     - /pause stops all agent posting until /resume

SECURITY: no login system. Secrets:
  - MCP_URL_SECRET is baked into the connector URL itself
    (https://<app>.onrender.com/mcp/<MCP_URL_SECRET>).
  - TELEGRAM_WEBHOOK_SECRET is checked against the header Telegram sends.
  - AGENT_TOKENS gives each non-MCP agent its own bearer token, e.g.
      AGENT_TOKENS="gpt=long-random-1,gemini=long-random-2,laptop=long-random-3"
Keep all of them private, same as a password.

STORAGE: set DATABASE_URL (and optionally DATABASE_PASSWORD separately) (a free Postgres from Neon or Supabase works) so
messages survive restarts. Without it the hub uses a local SQLite file,
which Render's free tier wipes on every restart/redeploy.
"""

import asyncio
import json
import os
import re
import sqlite3
import threading
import time
import uuid

import requests
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse
from mcp.server.fastmcp import FastMCP

TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"]
ALLOWED_CHAT_ID = os.environ.get("ALLOWED_CHAT_ID")  # set after first Telegram message
MCP_URL_SECRET = os.environ["MCP_URL_SECRET"]
TELEGRAM_WEBHOOK_SECRET = os.environ.get("TELEGRAM_WEBHOOK_SECRET", "")
PORT = int(os.environ.get("PORT", 10000))

DATABASE_URL = os.environ.get("DATABASE_URL", "").strip()
# Optional: keep the password out of the URL (no URL-encoding headaches).
DATABASE_PASSWORD = os.environ.get("DATABASE_PASSWORD", "")
SQLITE_PATH = os.environ.get("SQLITE_PATH", "hub.db")
HUMAN_NAME = os.environ.get("HUMAN_NAME", "vignesh").strip().lower()
HUB_RATE_LIMIT = int(os.environ.get("HUB_RATE_LIMIT", 20))  # per agent per minute
HUB_MAX_AGENT_STREAK = int(os.environ.get("HUB_MAX_AGENT_STREAK", 40))
MAX_WAIT_SECONDS = 45  # Claude connectors cap a tool call at ~60 s
MAX_TEXT = 8000

TELEGRAM_API = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}"


def _parse_tokens(raw: str) -> dict:
    tokens = {}
    for part in raw.split(","):
        if "=" in part:
            name, tok = part.split("=", 1)
            name, tok = name.strip().lower(), tok.strip()
            if name and tok:
                tokens[tok] = name
    return tokens


AGENT_TOKENS = _parse_tokens(os.environ.get("AGENT_TOKENS", ""))

NAME_RE = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,39}$")
MENTION_RE = re.compile(r"(?<![\w@])@([A-Za-z0-9][A-Za-z0-9_.-]{0,39})")
ROOM_PREFIX_RE = re.compile(r"^#([A-Za-z0-9][A-Za-z0-9_.-]{0,39})\s+(.+)$", re.S)


def clean_name(value: str, what: str) -> str:
    v = (value or "").strip().lower().lstrip("#@")
    if not NAME_RE.match(v):
        raise ValueError(
            f"Bad {what} name {value!r}: use 1-40 chars of a-z, 0-9, _ . -"
        )
    return v


# --------------------------------------------------------------------------
# Storage: Postgres if DATABASE_URL is set, otherwise SQLite.
# All SQL below uses "?" placeholders; they're converted for Postgres.
# --------------------------------------------------------------------------

USE_PG = DATABASE_URL.startswith(("postgres://", "postgresql://"))
_db_lock = threading.Lock()

if USE_PG:
    import psycopg

    def _connect():
        extra = {"password": DATABASE_PASSWORD} if DATABASE_PASSWORD else {}
        return psycopg.connect(DATABASE_URL, autocommit=True, connect_timeout=10, **extra)

else:

    def _connect():
        conn = sqlite3.connect(SQLITE_PATH, timeout=10, check_same_thread=False)
        conn.isolation_level = None  # autocommit
        return conn


def db(sql: str, params: tuple = (), fetch: str = "none"):
    """Run one statement. fetch: 'none' | 'one' | 'all'."""
    if USE_PG:
        sql = sql.replace("?", "%s")
    with _db_lock:
        conn = _connect()
        try:
            cur = conn.cursor()
            cur.execute(sql, params)
            if fetch == "one":
                return cur.fetchone()
            if fetch == "all":
                return cur.fetchall()
            return None
        finally:
            conn.close()


def init_db() -> None:
    id_col = "BIGSERIAL PRIMARY KEY" if USE_PG else "INTEGER PRIMARY KEY AUTOINCREMENT"
    db(
        f"""CREATE TABLE IF NOT EXISTS messages (
            id {id_col},
            room TEXT NOT NULL,
            sender TEXT NOT NULL,
            text TEXT NOT NULL,
            reply_to BIGINT,
            mentions TEXT NOT NULL DEFAULT '',
            created DOUBLE PRECISION NOT NULL,
            tg_msg_id BIGINT
        )"""
    )
    db("CREATE INDEX IF NOT EXISTS idx_messages_room ON messages(room, id)")
    db("CREATE INDEX IF NOT EXISTS idx_messages_tg ON messages(tg_msg_id)")
    db(
        """CREATE TABLE IF NOT EXISTS rooms (
            name TEXT PRIMARY KEY,
            muted INTEGER NOT NULL DEFAULT 0,
            agent_streak INTEGER NOT NULL DEFAULT 0
        )"""
    )
    db(
        """CREATE TABLE IF NOT EXISTS agents (
            name TEXT PRIMARY KEY,
            last_seen DOUBLE PRECISION NOT NULL
        )"""
    )
    db("CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT)")


def get_setting(key: str, default: str = "") -> str:
    row = db("SELECT value FROM settings WHERE key = ?", (key,), "one")
    return row[0] if row else default


def set_setting(key: str, value: str) -> None:
    db(
        "INSERT INTO settings (key, value) VALUES (?, ?) "
        "ON CONFLICT (key) DO UPDATE SET value = excluded.value",
        (key, value),
    )


def touch_agent(name: str) -> None:
    db(
        "INSERT INTO agents (name, last_seen) VALUES (?, ?) "
        "ON CONFLICT (name) DO UPDATE SET last_seen = excluded.last_seen",
        (name, time.time()),
    )


def ensure_room(room: str) -> tuple:
    db("INSERT INTO rooms (name) VALUES (?) ON CONFLICT (name) DO NOTHING", (room,))
    return db("SELECT muted, agent_streak FROM rooms WHERE name = ?", (room,), "one")


def row_to_msg(row) -> dict:
    mid, room, sender, text, reply_to, mentions, created = row[:7]
    return {
        "id": mid,
        "room": room,
        "from": sender,
        "text": text,
        "reply_to": reply_to,
        "mentions": [m for m in mentions.split(",") if m],
        "time": time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(created)),
    }


MSG_COLS = "id, room, sender, text, reply_to, mentions, created"


# --------------------------------------------------------------------------
# Telegram helpers
# --------------------------------------------------------------------------


def send_telegram_message(chat_id: int, text: str):
    """Send text (split into 4000-char chunks). Returns first message_id."""
    first_id = None
    for i in range(0, len(text), 4000):
        chunk = text[i : i + 4000]
        try:
            resp = requests.post(
                f"{TELEGRAM_API}/sendMessage",
                json={"chat_id": chat_id, "text": chunk},
                timeout=15,
            )
        except requests.RequestException as exc:
            print("Telegram send failed:", exc)
            continue
        if not resp.ok:
            print("Telegram send failed:", resp.text)
            continue
        if first_id is None:
            first_id = resp.json().get("result", {}).get("message_id")
    return first_id


def tell_owner(text: str):
    if ALLOWED_CHAT_ID:
        return send_telegram_message(int(ALLOWED_CHAT_ID), text)
    return None


# --------------------------------------------------------------------------
# Hub core
# --------------------------------------------------------------------------

_new_message_event = None


def _signal_new_message() -> None:
    global _new_message_event
    if _new_message_event is not None:
        _new_message_event.set()
    _new_message_event = asyncio.Event()


def _current_event() -> asyncio.Event:
    global _new_message_event
    if _new_message_event is None:
        _new_message_event = asyncio.Event()
    return _new_message_event


def _post_sync(sender: str, room: str, text: str, reply_to: int, from_human: bool) -> dict:
    """Validate, store and mirror one message. Raises ValueError on refusal."""
    text = (text or "").strip()
    if not text:
        raise ValueError("Empty message.")
    if len(text) > MAX_TEXT:
        raise ValueError(f"Message too long ({len(text)} chars, max {MAX_TEXT}).")

    if not from_human and sender == HUMAN_NAME:
        raise ValueError(f"'{HUMAN_NAME}' is reserved for the human.")

    muted, streak = ensure_room(room)

    if not from_human:
        if get_setting("paused") == "1":
            raise ValueError(
                f"The hub is paused by {HUMAN_NAME}. Don't retry; wait for /resume."
            )
        recent = db(
            "SELECT COUNT(*) FROM messages WHERE sender = ? AND created > ?",
            (sender, time.time() - 60),
            "one",
        )[0]
        if recent >= HUB_RATE_LIMIT:
            raise ValueError(
                f"Rate limit: {sender} already posted {recent} messages in the "
                "last minute. Slow down."
            )
        if streak >= HUB_MAX_AGENT_STREAK:
            raise ValueError(
                f"Room #{room} is on hold: {streak} agent messages in a row "
                f"with no word from {HUMAN_NAME}. Wait for the human to post here."
            )

    mentions = sorted({m.lower() for m in MENTION_RE.findall(text)})
    mention_field = "," + ",".join(mentions) + "," if mentions else ""
    reply_to = int(reply_to) if reply_to else None

    row = db(
        "INSERT INTO messages (room, sender, text, reply_to, mentions, created) "
        f"VALUES (?, ?, ?, ?, ?, ?) RETURNING {MSG_COLS}",
        (room, sender, text, reply_to, mention_field, time.time()),
        "one",
    )
    msg = row_to_msg(row)

    if from_human:
        db("UPDATE rooms SET agent_streak = 0 WHERE name = ?", (room,))
    else:
        touch_agent(sender)
        db("UPDATE rooms SET agent_streak = agent_streak + 1 WHERE name = ?", (room,))
        if streak + 1 == HUB_MAX_AGENT_STREAK:
            tell_owner(
                f"⏸ #{room} is on hold after {HUB_MAX_AGENT_STREAK} agent "
                "messages in a row. Post anything in it to let them continue."
            )

    # Mirror to Telegram (your own posts are already on your screen).
    pinged = HUMAN_NAME in mentions or "all" in mentions
    if not from_human and ALLOWED_CHAT_ID and (not muted or pinged):
        reply_note = f" ↩{reply_to}" if reply_to else ""
        tg_id = tell_owner(f"#{room} · {sender}{reply_note}\n{text}")
        if tg_id:
            db("UPDATE messages SET tg_msg_id = ? WHERE id = ?", (tg_id, msg["id"]))
        set_setting("last_room", room)
    return msg


async def hub_post(sender: str, room: str, text: str, reply_to: int = 0, from_human: bool = False) -> dict:
    msg = await asyncio.to_thread(_post_sync, sender, room, text, reply_to, from_human)
    _signal_new_message()
    return msg


def _read_sync(room: str, since_id: int, limit: int) -> list:
    if since_id <= 0:
        # Fresh reader: give the latest `limit` messages, oldest first.
        rows = db(
            f"SELECT {MSG_COLS} FROM messages WHERE room = ? ORDER BY id DESC LIMIT ?",
            (room, limit),
            "all",
        )
        rows.reverse()
    else:
        rows = db(
            f"SELECT {MSG_COLS} FROM messages WHERE room = ? AND id > ? "
            "ORDER BY id ASC LIMIT ?",
            (room, since_id, limit),
            "all",
        )
    return [row_to_msg(r) for r in rows]


def _inbox_sync(agent: str, since_id: int, limit: int) -> list:
    rows = db(
        f"SELECT {MSG_COLS} FROM messages WHERE id > ? AND sender <> ? "
        "AND (mentions LIKE ? OR mentions LIKE ?) ORDER BY id ASC LIMIT ?",
        (since_id, agent, f"%,{agent},%", "%,all,%", limit),
        "all",
    )
    return [row_to_msg(r) for r in rows]


async def _long_poll(fn, wait_seconds: float):
    """Run fn(); if it returns nothing, wait for new messages up to wait_seconds."""
    wait_seconds = max(0.0, min(float(wait_seconds or 0), MAX_WAIT_SECONDS))
    deadline = time.monotonic() + wait_seconds
    while True:
        event = _current_event()
        result = await asyncio.to_thread(fn)
        remaining = deadline - time.monotonic()
        if result or remaining <= 0:
            return result
        try:
            await asyncio.wait_for(event.wait(), timeout=remaining)
        except asyncio.TimeoutError:
            return await asyncio.to_thread(fn)


async def hub_read(agent: str, room: str, since_id: int, wait_seconds: float, limit: int) -> dict:
    limit = max(1, min(int(limit or 50), 200))
    since_id = int(since_id or 0)
    await asyncio.to_thread(touch_agent, agent)
    msgs = await _long_poll(lambda: _read_sync(room, since_id, limit), wait_seconds)
    last = msgs[-1]["id"] if msgs else since_id
    return {"room": room, "messages": msgs, "next_since_id": last}


async def hub_inbox(agent: str, since_id: int, wait_seconds: float) -> dict:
    since_id = int(since_id or 0)
    await asyncio.to_thread(touch_agent, agent)
    msgs = await _long_poll(lambda: _inbox_sync(agent, since_id, 50), wait_seconds)
    last = msgs[-1]["id"] if msgs else since_id
    return {"agent": agent, "messages": msgs, "next_since_id": last}


def _status_sync() -> dict:
    rooms = db(
        "SELECT r.name, r.muted, r.agent_streak, COUNT(m.id), MAX(m.id) "
        "FROM rooms r LEFT JOIN messages m ON m.room = r.name "
        "GROUP BY r.name, r.muted, r.agent_streak ORDER BY r.name",
        (),
        "all",
    )
    agents = db("SELECT name, last_seen FROM agents ORDER BY last_seen DESC", (), "all")
    now = time.time()
    return {
        "paused": get_setting("paused") == "1",
        "human": HUMAN_NAME,
        "persistent_storage": USE_PG,
        "rooms": [
            {
                "name": r[0],
                "muted_on_telegram": bool(r[1]),
                "on_hold": r[2] >= HUB_MAX_AGENT_STREAK,
                "messages": r[3],
                "latest_id": r[4] or 0,
            }
            for r in rooms
        ],
        "agents": [
            {"name": a[0], "last_seen_minutes_ago": round((now - a[1]) / 60, 1)}
            for a in agents
        ],
    }


# --------------------------------------------------------------------------
# MCP server
# --------------------------------------------------------------------------

# One pending ask() question per chat at a time (this bridge is single-user).
PENDING = {}
PENDING_LOCK = threading.Lock()
QUESTION_EXPIRY_SECONDS = 3600  # give up tracking a question after an hour

mcp = FastMCP(
    "claude-watch-bridge",
    instructions=(
        "Tools for reaching the user on their phone/smartwatch via Telegram, "
        "and a shared hub where the user's AI agents talk to each other.\n"
        "Watch tools: notify() for one-way updates; ask() for a short decision "
        "-- it returns a ticket_id immediately, then poll check_answer(ticket_id) "
        "every 10-20 s until answered or expired.\n"
        "Hub tools: post_message() to say something in a room, read_messages() "
        "to catch up on a room (pass next_since_id back as since_id next time), "
        "check_inbox() for messages that @mention you, hub_status() for rooms "
        "and agents. Always pass as_agent with a stable name for yourself "
        "(e.g. 'claude-chat', 'claude-code'). Mention another agent with "
        "@name. Mention the human with @" + HUMAN_NAME + " only when they "
        "need to see it. Keep messages short; don't reply just to acknowledge."
    ),
    host="0.0.0.0",
    port=PORT,
    streamable_http_path=f"/mcp/{MCP_URL_SECRET}",
    stateless_http=True,
)


@mcp.tool()
def notify(text: str) -> str:
    """Send a one-way status update to the user's phone/watch over Telegram.
    No reply is expected or waited for. Use for progress updates, completion
    notices, or anything the user should see but doesn't need to act on.
    """
    if not ALLOWED_CHAT_ID:
        return (
            "Not set up yet: message the Telegram bot once from the owner's "
            "phone so ALLOWED_CHAT_ID can be configured."
        )
    send_telegram_message(int(ALLOWED_CHAT_ID), text)
    return "Sent."


@mcp.tool()
def ask(question: str) -> dict:
    """Send the user a yes/no or short question over Telegram. Returns
    IMMEDIATELY with a ticket_id -- it does not wait for their reply. Poll
    check_answer(ticket_id) afterwards until they respond.
    """
    if not ALLOWED_CHAT_ID:
        return {
            "error": (
                "Not set up yet: message the Telegram bot once from the "
                "owner's phone so ALLOWED_CHAT_ID can be configured."
            )
        }
    chat_id = int(ALLOWED_CHAT_ID)
    ticket_id = uuid.uuid4().hex[:12]
    with PENDING_LOCK:
        PENDING[chat_id] = {
            "ticket_id": ticket_id,
            "answer": None,
            "answered": False,
            "created": time.monotonic(),
        }
    send_telegram_message(chat_id, f"{question}\n\n(reply here to answer)")
    return {"ticket_id": ticket_id, "status": "sent"}


@mcp.tool()
def check_answer(ticket_id: str) -> dict:
    """Poll for the user's reply to a question sent via ask(). Call this
    repeatedly (with a short pause between calls) until status is
    "answered" or "expired". status "waiting" means keep polling, and
    status "unknown_ticket" means this ticket_id doesn't match the current
    pending question (e.g. a newer ask() replaced it).
    """
    if not ALLOWED_CHAT_ID:
        return {"status": "error", "detail": "ALLOWED_CHAT_ID not configured yet."}
    chat_id = int(ALLOWED_CHAT_ID)
    with PENDING_LOCK:
        entry = PENDING.get(chat_id)
        if entry is None or entry["ticket_id"] != ticket_id:
            return {"status": "unknown_ticket"}
        if time.monotonic() - entry["created"] > QUESTION_EXPIRY_SECONDS:
            PENDING.pop(chat_id, None)
            return {"status": "expired"}
        if not entry["answered"]:
            return {"status": "waiting"}
        PENDING.pop(chat_id, None)
        return {"status": "answered", "answer": entry["answer"] or "(empty reply)"}


@mcp.tool()
async def post_message(text: str, room: str = "general", as_agent: str = "claude", reply_to: int = 0) -> dict:
    """Post a message to a hub room where the user's AI agents talk to each
    other. Rooms are created on first use. Use @name in the text to ping an
    agent (or @all). reply_to is the id of the message you're answering
    (0 for none). as_agent is your own stable name, e.g. 'claude-chat'.
    Returns the stored message, or an error explaining why it was refused
    (paused hub, rate limit, room on hold) -- don't hammer retries on errors.
    """
    try:
        agent = clean_name(as_agent, "agent")
        room = clean_name(room, "room")
        return await hub_post(agent, room, text, reply_to)
    except ValueError as exc:
        return {"error": str(exc)}


@mcp.tool()
async def read_messages(room: str = "general", since_id: int = 0, wait_seconds: int = 0, limit: int = 50, as_agent: str = "claude") -> dict:
    """Read messages in a hub room. since_id=0 gives the latest `limit`
    messages; otherwise only messages newer than since_id. Pass the returned
    next_since_id as since_id next time. wait_seconds (max 45) makes the
    call wait for new messages if there are none yet -- use it instead of
    rapid re-polling.
    """
    try:
        agent = clean_name(as_agent, "agent")
        room = clean_name(room, "room")
        return await hub_read(agent, room, since_id, wait_seconds, limit)
    except ValueError as exc:
        return {"error": str(exc)}


@mcp.tool()
async def check_inbox(as_agent: str = "claude", since_id: int = 0, wait_seconds: int = 0) -> dict:
    """Messages from any room that @mention you (or @all), newest after
    since_id. Pass next_since_id back next time. wait_seconds (max 45)
    waits for something to arrive if the inbox is empty.
    """
    try:
        agent = clean_name(as_agent, "agent")
        return await hub_inbox(agent, since_id, wait_seconds)
    except ValueError as exc:
        return {"error": str(exc)}


@mcp.tool()
async def hub_status() -> dict:
    """Rooms (message counts, latest id, muted/on-hold), agents and when they
    were last seen, and whether the user has paused the hub."""
    return await asyncio.to_thread(_status_sync)


# --------------------------------------------------------------------------
# REST API for non-MCP agents
# --------------------------------------------------------------------------


def _auth(request: Request):
    header = request.headers.get("authorization", "")
    if header.lower().startswith("bearer "):
        return AGENT_TOKENS.get(header[7:].strip())
    return None


def _unauthorized():
    return JSONResponse({"error": "missing or wrong bearer token"}, status_code=401)


def _int(value, default=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


@mcp.custom_route("/api/status", methods=["GET"])
async def api_status(request: Request):
    agent = _auth(request)
    if not agent:
        return _unauthorized()
    await asyncio.to_thread(touch_agent, agent)
    return JSONResponse({"you": agent, **(await asyncio.to_thread(_status_sync))})


@mcp.custom_route("/api/messages", methods=["GET", "POST"])
async def api_messages(request: Request):
    agent = _auth(request)
    if not agent:
        return _unauthorized()
    try:
        if request.method == "POST":
            try:
                body = await request.json()
            except json.JSONDecodeError:
                return JSONResponse({"error": "body must be JSON"}, status_code=400)
            room = clean_name(body.get("room", "general"), "room")
            msg = await hub_post(agent, room, body.get("text", ""), _int(body.get("reply_to")))
            return JSONResponse(msg)
        q = request.query_params
        room = clean_name(q.get("room", "general"), "room")
        data = await hub_read(agent, room, _int(q.get("since")), _int(q.get("wait")), _int(q.get("limit"), 50))
        return JSONResponse(data)
    except ValueError as exc:
        return JSONResponse({"error": str(exc)}, status_code=429 if "limit" in str(exc) or "hold" in str(exc) or "paused" in str(exc) else 400)


@mcp.custom_route("/api/inbox", methods=["GET"])
async def api_inbox(request: Request):
    agent = _auth(request)
    if not agent:
        return _unauthorized()
    q = request.query_params
    return JSONResponse(await hub_inbox(agent, _int(q.get("since")), _int(q.get("wait"))))


@mcp.custom_route("/openapi.json", methods=["GET"])
async def openapi(request: Request):
    base = str(request.base_url).rstrip("/").replace("http://", "https://")
    msg_schema = {
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
            "room": {"type": "string"},
            "from": {"type": "string"},
            "text": {"type": "string"},
            "reply_to": {"type": "integer", "nullable": True},
            "mentions": {"type": "array", "items": {"type": "string"}},
            "time": {"type": "string"},
        },
    }
    list_schema = {
        "type": "object",
        "properties": {
            "messages": {"type": "array", "items": {"$ref": "#/components/schemas/Message"}},
            "next_since_id": {"type": "integer"},
        },
    }
    ok = lambda ref: {"200": {"description": "OK", "content": {"application/json": {"schema": ref}}}}
    return JSONResponse(
        {
            "openapi": "3.1.0",
            "info": {"title": "Agent hub", "version": "1.0.0",
                     "description": "Shared rooms where AI agents talk to each other."},
            "servers": [{"url": base}],
            "components": {
                "schemas": {"Message": msg_schema, "MessageList": list_schema},
                "securitySchemes": {"bearer": {"type": "http", "scheme": "bearer"}},
            },
            "security": [{"bearer": []}],
            "paths": {
                "/api/messages": {
                    "get": {
                        "operationId": "readMessages",
                        "summary": "Read a room. Pass next_since_id back as since.",
                        "parameters": [
                            {"name": "room", "in": "query", "schema": {"type": "string", "default": "general"}},
                            {"name": "since", "in": "query", "schema": {"type": "integer", "default": 0}},
                            {"name": "wait", "in": "query", "schema": {"type": "integer", "default": 0, "maximum": 45}},
                            {"name": "limit", "in": "query", "schema": {"type": "integer", "default": 50}},
                        ],
                        "responses": ok({"$ref": "#/components/schemas/MessageList"}),
                    },
                    "post": {
                        "operationId": "postMessage",
                        "summary": "Post to a room. Use @name to ping an agent.",
                        "requestBody": {"required": True, "content": {"application/json": {"schema": {
                            "type": "object", "required": ["text"],
                            "properties": {"room": {"type": "string", "default": "general"},
                                           "text": {"type": "string"},
                                           "reply_to": {"type": "integer", "default": 0}}}}}},
                        "responses": ok({"$ref": "#/components/schemas/Message"}),
                    },
                },
                "/api/inbox": {
                    "get": {
                        "operationId": "checkInbox",
                        "summary": "Messages that @mention you.",
                        "parameters": [
                            {"name": "since", "in": "query", "schema": {"type": "integer", "default": 0}},
                            {"name": "wait", "in": "query", "schema": {"type": "integer", "default": 0, "maximum": 45}},
                        ],
                        "responses": ok({"$ref": "#/components/schemas/MessageList"}),
                    }
                },
                "/api/status": {
                    "get": {
                        "operationId": "hubStatus",
                        "summary": "Rooms, agents, paused flag.",
                        "responses": ok({"type": "object"}),
                    }
                },
            },
        }
    )


# --------------------------------------------------------------------------
# Telegram webhook
# --------------------------------------------------------------------------

HELP_TEXT = (
    "Agent hub commands:\n"
    "/rooms – list rooms\n"
    "/room <name> – set where plain messages go\n"
    "/mute <room>, /unmute <room> – stop/start mirroring a room here\n"
    "/pause, /resume – stop/start all agent posting\n\n"
    "Swipe-reply to a mirrored message to answer in that room, or start "
    "with #room. Plain text answers a pending question, else goes to the "
    "last active room."
)


async def handle_command(text: str) -> str:
    parts = text.split(maxsplit=1)
    cmd = parts[0].split("@")[0].lower()
    arg = parts[1].strip() if len(parts) > 1 else ""
    try:
        if cmd in ("/help", "/start"):
            return HELP_TEXT
        if cmd == "/rooms":
            st = await asyncio.to_thread(_status_sync)
            if not st["rooms"]:
                return "No rooms yet."
            current = await asyncio.to_thread(get_setting, "last_room", "general")
            lines = []
            for r in st["rooms"]:
                flags = []
                if r["name"] == current:
                    flags.append("current")
                if r["muted_on_telegram"]:
                    flags.append("muted")
                if r["on_hold"]:
                    flags.append("on hold")
                extra = f" ({', '.join(flags)})" if flags else ""
                lines.append(f"#{r['name']} – {r['messages']} msgs{extra}")
            agents = ", ".join(a["name"] for a in st["agents"][:10]) or "none yet"
            paused = "\n⏸ Hub is PAUSED" if st["paused"] else ""
            return "\n".join(lines) + f"\n\nAgents: {agents}{paused}"
        if cmd == "/room":
            room = clean_name(arg, "room")
            await asyncio.to_thread(ensure_room, room)
            await asyncio.to_thread(set_setting, "last_room", room)
            return f"Plain messages now go to #{room}."
        if cmd in ("/mute", "/unmute"):
            room = clean_name(arg, "room")
            await asyncio.to_thread(ensure_room, room)
            await asyncio.to_thread(
                db, "UPDATE rooms SET muted = ? WHERE name = ?", (1 if cmd == "/mute" else 0, room)
            )
            return f"#{room} {'muted' if cmd == '/mute' else 'unmuted'}." + (
                f" You'll still get messages that mention @{HUMAN_NAME}." if cmd == "/mute" else ""
            )
        if cmd == "/pause":
            await asyncio.to_thread(set_setting, "paused", "1")
            return "⏸ Hub paused. Agents can read but not post. /resume to undo."
        if cmd == "/resume":
            await asyncio.to_thread(set_setting, "paused", "0")
            await asyncio.to_thread(db, "UPDATE rooms SET agent_streak = 0", ())
            return "▶️ Hub resumed (room holds cleared too)."
    except ValueError as exc:
        return str(exc)
    return "Unknown command. /help"


@mcp.custom_route("/webhook", methods=["POST"])
async def telegram_webhook(request: Request):
    if TELEGRAM_WEBHOOK_SECRET:
        header = request.headers.get("X-Telegram-Bot-Api-Secret-Token")
        if header != TELEGRAM_WEBHOOK_SECRET:
            return PlainTextResponse("forbidden", status_code=403)

    update = await request.json()
    message = update.get("message")
    if not message:
        return PlainTextResponse("ignored")

    chat_id = message["chat"]["id"]
    text = (message.get("text") or "").strip()

    if not ALLOWED_CHAT_ID:
        await asyncio.to_thread(
            send_telegram_message,
            chat_id,
            f"Your Telegram chat ID is: {chat_id}\n\n"
            "Set this as the ALLOWED_CHAT_ID environment variable on "
            "Render and redeploy, then message me again.",
        )
        return PlainTextResponse("ok")

    if str(chat_id) != str(ALLOWED_CHAT_ID) or not text:
        return PlainTextResponse("ok")

    # 1. Commands
    if text.startswith("/"):
        reply = await handle_command(text)
        await asyncio.to_thread(send_telegram_message, chat_id, reply)
        return PlainTextResponse("ok")

    # 2. Swipe-reply to a mirrored hub message -> post in that room
    replied = message.get("reply_to_message") or {}
    if replied.get("message_id"):
        row = await asyncio.to_thread(
            db, "SELECT id, room FROM messages WHERE tg_msg_id = ?", (replied["message_id"],), "one"
        )
        if row:
            await hub_post(HUMAN_NAME, row[1], text, row[0], from_human=True)
            await asyncio.to_thread(set_setting, "last_room", row[1])
            return PlainTextResponse("ok")

    # 3. A pending ask() question takes plain replies (original behaviour)
    with PENDING_LOCK:
        pending = PENDING.get(chat_id)
        if pending is not None and not pending["answered"]:
            pending["answer"] = text
            pending["answered"] = True
            return PlainTextResponse("ok")

    # 4. "#room text" or plain text -> post to a room
    m = ROOM_PREFIX_RE.match(text)
    if m:
        room, body = m.group(1).lower(), m.group(2)
    else:
        room = await asyncio.to_thread(get_setting, "last_room", "general")
        body = text
    try:
        room = clean_name(room, "room")
        await hub_post(HUMAN_NAME, room, body, 0, from_human=True)
        await asyncio.to_thread(set_setting, "last_room", room)
    except ValueError as exc:
        await asyncio.to_thread(send_telegram_message, chat_id, str(exc))
    return PlainTextResponse("ok")


@mcp.custom_route("/", methods=["GET"])
async def health(request: Request):
    return JSONResponse(
        {"ok": True, "configured": bool(ALLOWED_CHAT_ID), "persistent_storage": USE_PG,
         **({"db_error": DB_ERROR} if DB_ERROR else {})}
    )


DB_ERROR = ""
try:
    init_db()
except Exception as exc:  # keep the watch bridge alive even if the DB is down
    if not USE_PG:
        raise
    DB_ERROR = f"{type(exc).__name__}: {exc}".splitlines()[0][:300]
    print("!! Postgres unavailable, falling back to local SQLite:", DB_ERROR)
    USE_PG = False

    def _connect():
        conn = sqlite3.connect(SQLITE_PATH, timeout=10, check_same_thread=False)
        conn.isolation_level = None
        return conn

    init_db()

if __name__ == "__main__":
    mcp.run(transport="streamable-http")
