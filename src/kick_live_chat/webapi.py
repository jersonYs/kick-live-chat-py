"""Public, token-free channel data from Kick's *unofficial* web API (the same JSON kick.com's site uses).

Use it for things the official API can't do without a token: is a channel live, follower counts, emotes,
clips, videos. It rides the same Cloudflare-resilient fetcher as the channel resolver. Field names can change
without notice; the raw JSON is always available in ``.raw``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .constants import normalize_slug
from .errors import ValidationError
from .util import as_dict
from .web import WebFetcher


@dataclass(frozen=True, slots=True, kw_only=True)
class PublicChannel:
    slug: str
    channel_id: int | None
    user_id: int | None
    username: str
    chatroom_id: int | None
    followers_count: int | None
    verified: bool
    is_live: bool
    viewer_count: int
    title: str | None
    category: str | None
    started_at: str | None
    profile_picture: str | None
    banner: str | None
    bio: str | None
    raw: dict[str, Any] = field(repr=False, default_factory=dict)


def _int(v: Any) -> int | None:
    return v if isinstance(v, int) and not isinstance(v, bool) else None


def parse_public_channel(slug: str, body: Any) -> PublicChannel:
    b = body if isinstance(body, dict) else {}
    user = as_dict(b.get("user"))
    live = b.get("livestream") if isinstance(b.get("livestream"), dict) else None
    cats = live.get("categories") if live and isinstance(live.get("categories"), list) else []
    cat = (
        cats[0].get("name")
        if cats and isinstance(cats[0], dict)
        else (live.get("category", {}).get("name") if live and isinstance(live.get("category"), dict) else None)
    )
    chatroom = as_dict(b.get("chatroom"))
    banner = b.get("banner_image")
    return PublicChannel(
        slug=str(b.get("slug") or slug),
        channel_id=_int(b.get("id")),
        user_id=_int(b.get("user_id") if b.get("user_id") is not None else user.get("id")),
        username=str(user.get("username") or ""),
        chatroom_id=_int(chatroom.get("id")),
        followers_count=_int(b.get("followers_count", b.get("followersCount"))),
        verified=bool(b.get("verified")),
        is_live=live is not None and live.get("is_live", True) is not False,
        viewer_count=_int(live.get("viewer_count")) or 0 if live else 0,
        title=live.get("session_title") if live else None,
        category=cat,
        started_at=live.get("created_at") or live.get("start_time") if live else None,
        profile_picture=user.get("profile_pic") or None,
        banner=banner.get("url") if isinstance(banner, dict) else (banner or None),
        bio=user.get("bio") or None,
        raw=b,
    )


class KickWebApi:
    """``await KickWebApi().get_channel("xqc")``"""

    def __init__(self, fetcher: WebFetcher | None = None) -> None:
        self.web = fetcher or WebFetcher()

    @staticmethod
    def _slug(value: str) -> str:
        slug = normalize_slug(value)
        if not slug:
            raise ValidationError("Channel name is empty.")
        return slug

    async def get_channel(self, channel: str) -> PublicChannel:
        slug = self._slug(channel)
        return parse_public_channel(slug, await self.web.get_json(f"channels/{slug}", what=f'channel "{slug}"'))

    async def is_live(self, channel: str) -> bool:
        return (await self.get_channel(channel)).is_live

    async def get_emotes(self, channel: str) -> list[dict[str, Any]]:
        """Emote sets of a channel (channel emotes, global, emoji) as Kick's raw JSON."""
        slug = self._slug(channel)
        data = await self.web.get_json(f"https://kick.com/emotes/{slug}", what=f'emotes of "{slug}"')
        return data if isinstance(data, list) else []

    async def get_clips(self, channel: str, *, sort: str = "view", time: str = "all") -> list[dict[str, Any]]:
        """Clips of a channel. ``sort``: ``view`` or ``date``; ``time``: ``day``, ``week``, ``month``, ``all``."""
        slug = self._slug(channel)
        if sort not in ("view", "date"):
            raise ValidationError('sort must be "view" or "date".')
        if time not in ("day", "week", "month", "all"):
            raise ValidationError('time must be "day", "week", "month" or "all".')
        data = await self.web.get_json(f"channels/{slug}/clips?sort={sort}&time={time}", what=f'clips of "{slug}"')
        clips = data.get("clips") if isinstance(data, dict) else data
        return clips if isinstance(clips, list) else []

    async def get_videos(self, channel: str) -> list[dict[str, Any]]:
        """Past broadcasts (VODs) of a channel."""
        slug = self._slug(channel)
        data = await self.web.get_json(f"channels/{slug}/videos", what=f'videos of "{slug}"')
        return data if isinstance(data, list) else []
