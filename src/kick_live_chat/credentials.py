from __future__ import annotations

import re
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import httpx

from .constants import (
    BROWSER_UA,
    FALLBACK_PUSHER_APP_KEY,
    FALLBACK_PUSHER_CLUSTER,
    KICK_REALTIME_CONNECTION_URL,
)


@dataclass(frozen=True, slots=True)
class PusherCredentials:
    app_key: str
    cluster: str


#: Returns the Pusher app key + cluster to connect with. Plug in your own if you prefer.
CredentialsResolver = Callable[[], Awaitable[PusherCredentials]]

FALLBACK_CREDENTIALS = PusherCredentials(app_key=FALLBACK_PUSHER_APP_KEY, cluster=FALLBACK_PUSHER_CLUSTER)

# Both values end up in the WebSocket URL (the cluster in the host name), so validate strictly.
_KEY_RE = re.compile(r"^[a-z0-9]{10,40}$", re.IGNORECASE)
_CLUSTER_RE = re.compile(r"^[a-z0-9]{2,12}$", re.IGNORECASE)


def build_pusher_url(c: PusherCredentials) -> str:
    return f"wss://ws-{c.cluster}.pusher.com/app/{c.app_key}?protocol=7&client=js&version=8.4.0&flash=false"


def extract_credentials(payload: Any) -> PusherCredentials | None:
    """Kick's negotiation response has been seen in more than one shape, so accept them all:

    * ``{"data": {"connections": [{"provider": "pusher", "credentials": {"app_key", "cluster"}}]}}``
    * ``{"data": {"pusher": {"key", "cluster"}}}``
    """
    root = payload if isinstance(payload, dict) else {}
    d = root.get("data", root)
    if not isinstance(d, dict):
        return None
    candidates: list[Any] = []
    conns = d.get("connections")
    if isinstance(conns, list):
        for c in conns:
            if isinstance(c, dict) and (not c.get("provider") or c.get("provider") == "pusher"):
                candidates.append(c.get("credentials") or c)
    candidates += [d.get("pusher"), d.get("credentials"), d]
    for c in candidates:
        if not isinstance(c, dict):
            continue
        key = c.get("app_key") or c.get("key") or c.get("appKey")
        cluster = c.get("cluster")
        if isinstance(key, str) and isinstance(cluster, str) and _KEY_RE.match(key) and _CLUSTER_RE.match(cluster):
            return PusherCredentials(app_key=key, cluster=cluster)
    return None


def create_credentials_resolver(
    *,
    url: str = KICK_REALTIME_CONNECTION_URL,
    timeout: float = 8.0,
    fallback: PusherCredentials = FALLBACK_CREDENTIALS,
    client: httpx.AsyncClient | None = None,
) -> CredentialsResolver:
    """Asks Kick for the current Pusher credentials; falls back silently if that fails."""

    async def resolve() -> PusherCredentials:
        http = client or httpx.AsyncClient()
        try:
            res = await http.post(
                url,
                headers={
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                    "User-Agent": BROWSER_UA,
                    "Origin": "https://kick.com",
                    "Referer": "https://kick.com/",
                },
                # Offer only pusher: if centrifugo is offered, Kick answers with a centrifugo URL instead.
                json={
                    "client": {"id": str(uuid.uuid4()), "type": "web"},
                    "capabilities": {"accepted_providers": [{"provider": "pusher"}]},
                },
                timeout=timeout,
            )
            if res.is_success:
                found = extract_credentials(res.json())
                if found:
                    return found
        except (httpx.HTTPError, ValueError):
            pass  # network error, timeout, Cloudflare... use the fallback
        finally:
            if client is None:
                await http.aclose()
        return fallback

    return resolve


default_credentials_resolver: CredentialsResolver = create_credentials_resolver()
