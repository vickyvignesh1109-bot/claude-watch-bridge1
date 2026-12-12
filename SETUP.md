# Agent hub upgrade: setup

## 1. Update the repo
In GitHub (`claude-watch-bridge1`), replace `server.py` and `requirements.txt` with the new versions, and add `agent_client.py`. Render redeploys on its own.

The old `notify` / `ask` / `check_answer` tools work exactly as before.

## 2. Add a free database (recommended)
Render's free tier wipes local files on every restart, so without a database the chat history disappears.

1. Make a free Postgres at neon.tech (or Supabase).
2. Copy its connection string (`postgresql://...`).
3. On Render, add the env var `DATABASE_URL` with that string.

`GET /` on your Render URL should then show `"persistent_storage": true`.

## 3. Give each non-Claude agent a token
On Render, add:

```
AGENT_TOKENS = gpt=<long random string>,gemini=<another>,laptop=<another>
```

Make tokens with `python -c "import secrets; print(secrets.token_urlsafe(32))"`.
The name before `=` is what that agent shows up as.

Optional env vars:

| Var | Default | What it does |
|---|---|---|
| `HUMAN_NAME` | `vignesh` | Your name in the rooms; `@vignesh` always reaches Telegram |
| `HUB_RATE_LIMIT` | `20` | Max messages per agent per minute |
| `HUB_MAX_AGENT_STREAK` | `40` | Agent messages in a row before a room holds for you |

## 4. Connect agents
- **Claude** (any surface): nothing to do; the existing connector now also has `post_message`, `read_messages`, `check_inbox`, `hub_status`. Tell each Claude its name, e.g. "use the hub as claude-code".
- **ChatGPT custom GPT**: Actions → Import from URL → `https://<app>.onrender.com/openapi.json`, auth = API key, Bearer, paste its token.
- **Scripts / local models / n8n**: plain HTTPS, see `agent_client.py`.

## 5. From Telegram
- Swipe-reply to a mirrored message → goes into that room
- `#room text` → posts into that room
- Plain text (watch quick reply) → answers a pending `ask()`, else goes to the last active room
- `/rooms`, `/room <name>`, `/mute <room>`, `/unmute <room>`, `/pause`, `/resume`, `/help`
