from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import httpx

from .constants import DEFAULT_HTTP_TIMEOUT, KICK_WEB_API, normalize_slug
from .errors import ResolveError, ValidationError
from .util import as_dict
from .web import WebFetcher


@dataclass(slots=True)
class ResolvedChannel:
    slug: str
    chatroom_id: int
    #: Needed to send messages / moderate. Optional: it can be looked up later via the public API.
    broadcaster_user_id: int | None = None
    #: Kick's channel id. Only used to also listen for live/offline events.
    channel_id: int | None = None


#: Turns a channel slug into the ids the client needs. Plug in your own if you prefer.
ChannelResolver = Callable[[str], Awaitable[ResolvedChannel]]


def to_resolved(slug: str, body: Any) -> ResolvedChannel:
    chatroom = body.get("chatroom") if isinstance(body, dict) else None
    chatroom_id = chatroom.get("id") if isinstance(chatroom, dict) else None
    if not isinstance(chatroom_id, int) or isinstance(chatroom_id, bool) or chatroom_id <= 0:
        raise ResolveError(f'Channel "{slug}" response has no chatroom id (Kick may have changed its API).')
    user = as_dict(body.get("user"))
    uid = body.get("user_id", user.get("id"))
    channel_id = body.get("id")
    return ResolvedChannel(
        slug=slug,
        chatroom_id=chatroom_id,
        broadcaster_user_id=uid if isinstance(uid, int) and not isinstance(uid, bool) else None,
        channel_id=channel_id if isinstance(channel_id, int) and not isinstance(channel_id, bool) else None,
    )


def create_resolver(
    *,
    base_url: str = KICK_WEB_API,
    curl_fallback: bool = True,
    impersonate: bool = True,
    timeout: float = DEFAULT_HTTP_TIMEOUT,
    client: httpx.AsyncClient | None = None,
    fetcher: WebFetcher | None = None,
) -> ChannelResolver:
    """The default resolver: Kick's web API through :class:`~kick_live_chat.web.WebFetcher`."""
    web = fetcher or WebFetcher(
        base_url=base_url, curl_fallback=curl_fallback, impersonate=impersonate, timeout=timeout, client=client
    )

    async def resolve(value: str) -> ResolvedChannel:
        slug = normalize_slug(value)
        if not slug:
            raise ValidationError("Channel name is empty.")
        body = await web.get_json(f"channels/{slug}", what=f'the lookup for "{slug}"')
        return to_resolved(slug, body)

    return resolve


default_resolver: ChannelResolver = create_resolver()
