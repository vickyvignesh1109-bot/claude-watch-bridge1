"""
A real MCP server so Claude can be given a URL once (Settings -> Connectors
-> Add custom connector) and from then on just HAS two tools available,
in every session:

  notify(text)                        -> push an update to your Telegram/watch
  ask_human(question, timeout_seconds) -> ask + wait for your watch reply

No curl, no copy-pasting secrets into prompts -- once connected, Claude
just calls the tools like any other tool.

It also runs the Telegram side: a /webhook route that Telegram calls
when you message the bot, so replies can resolve a pending ask_human()
call.

SECURITY: this app has no login system. Two secrets protect it:
  - MCP_URL_SECRET is baked into the connector URL itself
    (https://<app>.onrender.com/mcp/<MCP_URL_SECRET>) -- only someone
    who has that exact URL can reach the tools.
  - TELEGRAM_WEBHOOK_SECRET is checked against the header Telegram sends
    (set via setWebhook's secret_token) so randoms can't POST fake
    Telegram messages to your /webhook endpoint.
Keep both secrets private, same as a password.
"""

import os
import threading

import requests
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse
from mcp.server.fastmcp import FastMCP

TELEGRAM_TOKEN = os.environ["TELEGRAM_TOKEN"]
ALLOWED_CHAT_ID = os.environ.get("ALLOWED_CHAT_ID")  # set after first Telegram message
MCP_URL_SECRET = os.environ["MCP_URL_SECRET"]
TELEGRAM_WEBHOOK_SECRET = os.environ.get("TELEGRAM_WEBHOOK_SECRET", "")
PORT = int(os.environ.get("PORT", 10000))

TELEGRAM_API = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}"

# chat_id -> {"event": threading.Event, "answer": str or None}
PENDING = {}
PENDING_LOCK = threading.Lock()


def send_telegram_message(chat_id: int, text: str) -> None:
    for i in range(0, len(text), 4000):
        chunk = text[i : i + 4000]
        resp = requests.post(
            f"{TELEGRAM_API}/sendMessage",
            json={"chat_id": chat_id, "text": chunk},
            timeout=15,
        )
        if not resp.ok:
            print("Telegram send failed:", resp.text)


mcp = FastMCP(
    "claude-watch-bridge",
    instructions=(
        "Tools for reaching the user on their phone/smartwatch via Telegram. "
        "Use notify() for one-way status updates (no reply needed). Use "
        "ask_human() when you need a yes/no or short decision from the user "
        "before continuing -- it blocks until they reply or times out."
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
def ask_human(question: str, timeout_seconds: int = 240) -> str:
    """Ask the user a yes/no or short question over Telegram and WAIT for
    their reply (e.g. answered from a smartwatch quick-reply). Blocks up to
    timeout_seconds (max ~570). Returns their reply text, or a note that no
    reply arrived in time.
    """
    if not ALLOWED_CHAT_ID:
        return (
            "Not set up yet: message the Telegram bot once from the owner's "
            "phone so ALLOWED_CHAT_ID can be configured."
        )
    chat_id = int(ALLOWED_CHAT_ID)
    timeout_seconds = min(float(timeout_seconds), 570)
    event = threading.Event()
    with PENDING_LOCK:
        PENDING[chat_id] = {"event": event, "answer": None}

    send_telegram_message(chat_id, f"{question}\n\n(reply here to answer)")

    got_reply = event.wait(timeout=timeout_seconds)
    with PENDING_LOCK:
        entry = PENDING.pop(chat_id, None)

    if not got_reply:
        return "(no reply from the user within the timeout)"
    return entry["answer"] if entry and entry["answer"] else "(empty reply)"


@mcp.custom_route("/webhook", methods=["POST"])
async def telegram_webhook(request: Request):
    if TELEGRAM_WEBHOOK_SECRET:
        header = request.headers.get("X-Telegram-Bot-Api-Secret-Token")
        if header != TELEGRAM_WEBHOOK_SECRET:
            return PlainTextResponse("forbidden", status_code=403)

    update = await request.json()
    message = update.get("message") or update.get("edited_message")
    if not message:
        return PlainTextResponse("ignored")

    chat_id = message["chat"]["id"]
    text = message.get("text", "")

    if not ALLOWED_CHAT_ID:
        send_telegram_message(
            chat_id,
            f"Your Telegram chat ID is: {chat_id}\n\n"
            "Set this as the ALLOWED_CHAT_ID environment variable on "
            "Render and redeploy, then message me again.",
        )
        return PlainTextResponse("ok")

    if str(chat_id) != str(ALLOWED_CHAT_ID):
        return PlainTextResponse("ok")

    with PENDING_LOCK:
        pending = PENDING.get(chat_id)
        if pending is not None:
            pending["answer"] = text
            pending["event"].set()
        # If nothing is pending, we just drop the message -- this bridge
        # is for notify/ask_human, not open-ended chat.

    return PlainTextResponse("ok")


@mcp.custom_route("/", methods=["GET"])
async def health(request: Request):
    return JSONResponse({"ok": True, "configured": bool(ALLOWED_CHAT_ID)})


if __name__ == "__main__":
    mcp.run(transport="streamable-http")
