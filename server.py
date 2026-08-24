"""
A real MCP server so Claude can be given a URL once (Settings -> Connectors
-> Add custom connector) and from then on just HAS three tools available,
in every session:

  notify(text)                 -> push an update to your Telegram/watch
  ask(question)                -> send a question, returns a ticket_id right away
  check_answer(ticket_id)      -> quick poll: "waiting" or your actual reply

No curl, no copy-pasting secrets into prompts -- once connected, Claude
just calls the tools like any other tool.

Why ask/check_answer instead of one blocking call: Claude's custom
connectors cap a single tool call at ~60 seconds. A human can easily take
longer than that to glance at a watch and reply, so instead of one long
blocking call, `ask` returns instantly and Claude polls `check_answer`
every so often (each poll is fast, well under the cap) until you reply.

It also runs the Telegram side: a /webhook route that Telegram calls
when you message the bot, which resolves whatever question is pending.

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
import time
import uuid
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

# One pending question per chat at a time (this bridge is single-user).
# {"ticket_id": str, "answer": str or None, "answered": bool, "created": float}
PENDING = {}
PENDING_LOCK = threading.Lock()

QUESTION_EXPIRY_SECONDS = 3600  # give up tracking a question after an hour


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
        "ask() when you need a yes/no or short decision from the user -- it "
        "returns a ticket_id immediately (it does NOT wait). Then call "
        "check_answer(ticket_id) repeatedly (e.g. every 10-20 seconds, with "
        "a short pause between calls) until it reports the user's reply or "
        "that the question expired. Do not treat ask() itself as blocking."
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
        if pending is not None and not pending["answered"]:
            pending["answer"] = text
            pending["answered"] = True
        # If nothing is pending, we just drop the message -- this bridge
        # is for notify/ask/check_answer, not open-ended chat.

    return PlainTextResponse("ok")


@mcp.custom_route("/", methods=["GET"])
async def health(request: Request):
    return JSONResponse({"ok": True, "configured": bool(ALLOWED_CHAT_ID)})


if __name__ == "__main__":
    mcp.run(transport="streamable-http")
