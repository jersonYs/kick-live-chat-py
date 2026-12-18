# kick-live-chat (Python)

Read and moderate **Kick.com live chat** from Python with `asyncio`. No token needed to read. Fully typed, small dependencies (`websockets`, `httpx`).

A Python port of the npm package `kick-live-chat`, plus everything the npm version does not have (see below).

```bash
pip install kick-live-chat                 # core
pip install "kick-live-chat[all]"          # + webhooks, ASGI server, TLS impersonation
```

Python 3.10+.

## Quick start

```python
import asyncio
from kick_live_chat import ChatClient

async def main():
    async with ChatClient() as client:
        await client.join_all(["xqc", "kick"])
        async for msg in client.messages():
            print(f"#{msg.channel} {msg.sender.username}: {msg.text}")

asyncio.run(main())
```

Or with decorators: `@client.on("message")`, then `await client.run_forever()`.

Sending and moderating needs an OAuth token (`chat:write`, `moderation:ban`, ...):

```python
client = ChatClient(access_token="...")          # a string, or a TokenManager that refreshes itself
await client.say("mychannel", "hola")
await client.timeout("mychannel", "someone", 10 * 60, reason="spam")   # seconds
await client.ban("mychannel", "someone")
```

CLI: `kick-chat watch xqc --log chat.db`, `kick-chat info xqc`, `kick-chat login`, `kick-chat serve xqc`.

## What is in the box

| Area | What you get |
|---|---|
| Chat client | Pusher WebSocket, auto-reconnect with backoff, **connection pool (100 channels per connection)**, `async for client.messages()`, `async with`, decorator events, message cache, chat-room state |
| Events | message, reply, delete, ban, unban, subscription, gifted subs, **kicks gifted**, host, poll update/delete, pin/unpin, chat cleared, live/offline, followers update, lucky users, reward redeemed, chatroom settings |
| Official API | chat, moderation (ban/timeout/delete), channels, users, categories, livestreams, kicks leaderboard, public key, event subscriptions, rewards and redemptions |
| Auth | OAuth 2.1 + PKCE, `login_interactive`, `FileTokenStore`, `TokenManager` (single-flight refresh) |
| **AutoMod** | rules (links, blocked words, caps, repetition, flood, emote/mention/char spam, personal info...), escalation ladder, strike decay, exempt roles, dry run |
| **Commands** | `CommandBot`: aliases, typed args, permissions, cooldowns, cogs, auto `!help` |
| **Timers** | `TimerManager`: rotating messages, minimum chat activity, only-when-live |
| **Storage / stats** | `ChatLogger` (SQLite, search, top chatters/gifters, JSONL export), `ChatStats` |
| **Webhooks** | `WebhookReceiver` with RSA-SHA256 signature check, replay and duplicate protection, bridge to client events |
| **Overlays** | pure ASGI app: SSE `/events`, WebSocket `/ws`, `/webhook`, `/health`, token auth |
| **Emotes** | Kick + 7TV emotes, safe HTML rendering |
| **Public data** | `KickWebApi` (is live, followers, clips, videos), Cloudflare-resilient fetching (httpx → curl_cffi → curl) |
| **Testing** | `kick_live_chat.testing`: `FakePusherServer`, `fake_resolver`, `chat_payload` — test your bot without Kick |

See [`examples/`](examples) for a reader, moderation bot, command bot, overlay relay and webhook server.

## Differences from the npm version

- Durations are **seconds** in the library API (`parse_duration("10m")` returns minutes, as Kick's API wants).
- Errors are `KickPermissionError`, `KickConnectionError`, `RequestTimeoutError` (they do not shadow Python builtins).
- `msg.reply(text)` sends a reply; `msg.replied_to` is the info about the message it answers.

## Honest caveats

- The slug → chatroom lookup and the Pusher connection use Kick's **unofficial** web endpoints. They can change without notice.
- The official-API extras (rewards, redemptions, categories, livestreams, leaderboard, subscriptions), the **webhook payload shapes**, 7TV and the `curl_cffi` path were written from public docs and tested **only against mocks**, not live Kick. Check them against your account before relying on them.
- Cloudflare may block plain HTTP clients; `pip install "kick-live-chat[impersonate]"` helps.

## Development

```bash
pip install -e ".[dev]"
pytest          # 117 tests, no network
ruff check . && mypy src
python -m build && twine check dist/*
```

MIT licensed.
