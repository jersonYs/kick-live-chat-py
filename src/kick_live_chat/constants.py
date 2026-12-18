"""Everything that depends on Kick's *unofficial* web client lives here, so that if Kick changes
something there is exactly one file to fix. Durations are in **seconds** across the whole library."""

from __future__ import annotations

import re

# Kick rotated its Pusher app key in October 2026. The client asks Kick for the current
# credentials before every connect and only uses these as a fallback.
FALLBACK_PUSHER_APP_KEY = "34bf7a0ff419a2a775b9"
FALLBACK_PUSHER_CLUSTER = "us2"

#: Endpoint kick.com's own web client uses to negotiate its realtime connection.
KICK_REALTIME_CONNECTION_URL = "https://web.kick.com/api/v1/realtime/connection"
#: Unofficial web API (slug -> chatroom id, public channel data).
KICK_WEB_API = "https://kick.com/api/v2"
#: Official public API.
KICK_PUBLIC_API = "https://api.kick.com/public/v1"
#: OAuth 2.1 server (authorize, token, revoke).
KICK_OAUTH_BASE = "https://id.kick.com"

DEFAULT_ACTIVITY_TIMEOUT = 120.0
DEFAULT_HTTP_TIMEOUT = 15.0
DEFAULT_CONNECT_TIMEOUT = 15.0
DEFAULT_PONG_TIMEOUT = 30.0

#: Kick chat limits: 500 user-perceived characters AND 2048 UTF-8 bytes.
MAX_MESSAGE_GRAPHEMES = 500
MAX_MESSAGE_BYTES = 2048
#: Moderation API limits.
MAX_TIMEOUT_MINUTES = 10_080
MAX_BAN_REASON_GRAPHEMES = 100
#: Pusher allows 100 channel subscriptions per connection. The client opens more connections as needed.
MAX_CHANNELS_PER_CONNECTION = 100

BROWSER_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
)


def chatroom_channel_name(chatroom_id: int) -> str:
    return f"chatrooms.{chatroom_id}.v2"


def channel_channel_name(channel_id: int) -> str:
    return f"channel.{channel_id}"


_CHANNEL_RE = re.compile(r"^channel[._](\d+)$")
_CHATROOM_RE = re.compile(r"^chatrooms?[._](\d+)")


def parse_channel_id(channel: str | None) -> int | None:
    m = _CHANNEL_RE.match(channel or "")
    return int(m.group(1)) if m else None


def parse_chatroom_id(channel: str | None) -> int | None:
    m = _CHATROOM_RE.match(channel or "")
    return int(m.group(1)) if m else None


def normalize_slug(value: str) -> str:
    """Kick slugs are lowercase and use ``-`` where usernames use ``_``."""
    s = value.strip()
    if s.startswith("#"):
        s = s[1:]
    return s.lower().replace("_", "-")
