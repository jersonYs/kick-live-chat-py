"""Typed async wrapper over Kick's **official** public API (https://docs.kick.com).

Covers chat, moderation, channels, users, categories, livestreams, Kicks leaderboard, event subscriptions
(webhooks), channel rewards and redemptions. Endpoints beyond chat/moderation/channels/users follow Kick's
public documentation and have only been exercised against mocks.
"""

from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, Union

import httpx

from .auth import TokenProvider
from .constants import (
    DEFAULT_HTTP_TIMEOUT,
    KICK_PUBLIC_API,
    MAX_BAN_REASON_GRAPHEMES,
    MAX_MESSAGE_BYTES,
    MAX_MESSAGE_GRAPHEMES,
)
from .errors import AuthError, NotFoundError, ValidationError, to_error
from .http import kick_request
from .util import BoundedDict, as_dict, fits_in_one_message, truncate_graphemes

TokenSource = Union[str, Callable[[], str | None | Awaitable[str | None]], TokenProvider]  # noqa: UP007, RUF036


@dataclass(frozen=True, slots=True, kw_only=True)
class SayResult:
    is_sent: bool
    #: Id of the (first) message sent.
    message_id: str
    #: Ids of every chunk when a long text was split.
    message_ids: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True, kw_only=True)
class Category:
    id: int
    name: str
    thumbnail: str | None = None
    viewer_count: int | None = None
    tags: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True, kw_only=True)
class StreamInfo:
    is_live: bool = False
    is_mature: bool = False
    language: str | None = None
    start_time: str | None = None
    viewer_count: int = 0
    thumbnail: str | None = None
    custom_tags: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True, kw_only=True)
class ChannelInfo:
    broadcaster_user_id: int
    slug: str
    stream_title: str
    description: str
    stream: StreamInfo
    banner_picture: str | None = None
    category: Category | None = None
    active_subscribers_count: int | None = None
    canceled_subscribers_count: int | None = None
    active_gifted_subscribers_count: int | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class UserInfo:
    user_id: int
    name: str
    email: str | None = None
    profile_picture: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class TokenInfo:
    active: bool
    scopes: tuple[str, ...] = ()
    client_id: str | None = None
    #: Epoch seconds.
    expires_at: float | None = None
    token_type: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class Livestream:
    broadcaster_user_id: int
    slug: str = ""
    stream_title: str = ""
    viewer_count: int = 0
    language: str | None = None
    has_mature_content: bool = False
    started_at: str | None = None
    thumbnail: str | None = None
    category: Category | None = None
    profile_picture: str | None = None
    channel_id: int | None = None
    tags: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True, kw_only=True)
class KicksLeaderboardEntry:
    user_id: int | None
    username: str
    gifted_amount: int
    rank: int | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class EventSubscription:
    id: str
    event: str
    version: int
    broadcaster_user_id: int | None = None
    method: str = "webhook"
    app_id: str | None = None
    created_at: str | None = None
    updated_at: str | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class SubscribeResult:
    name: str
    version: int
    subscription_id: str | None = None
    error: str | None = None

    @property
    def ok(self) -> bool:
        return self.error is None and self.subscription_id is not None


@dataclass(frozen=True, slots=True, kw_only=True)
class Reward:
    id: str
    title: str
    cost: int
    description: str = ""
    background_color: str | None = None
    is_enabled: bool = True
    is_paused: bool = False
    is_user_input_required: bool = False
    should_redemptions_skip_request_queue: bool = False
    raw: dict[str, Any] = field(default_factory=dict, repr=False)


@dataclass(frozen=True, slots=True, kw_only=True)
class Redemption:
    id: str
    status: str
    redeemer_user_id: int | None = None
    user_input: str | None = None
    redeemed_at: str | None = None
    reward_id: str | None = None
    raw: dict[str, Any] = field(default_factory=dict, repr=False)


@dataclass(frozen=True, slots=True, kw_only=True)
class RedemptionsPage:
    reward: Reward | None
    redemptions: tuple[Redemption, ...]


@dataclass(slots=True, kw_only=True)
class UpdateChannelOptions:
    stream_title: str | None = None
    category_id: int | None = None
    custom_tags: list[str] | None = None


def _positive_int(value: Any, label: str) -> int:
    if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
        raise ValidationError(f"{label} must be a positive integer (got {value!r}).")
    return value


def _s(v: Any, fallback: str = "") -> str:
    return v if isinstance(v, str) else fallback


def _opt(v: Any) -> str | None:
    return v if isinstance(v, str) and v else None


def _int(v: Any, default: int = 0) -> int:
    try:
        return int(v)
    except (TypeError, ValueError):
        return default


def _category(c: Any) -> Category | None:
    if not isinstance(c, dict) or not isinstance(c.get("id"), int):
        return None
    tags = c.get("tags")
    return Category(
        id=c["id"],
        name=_s(c.get("name")),
        thumbnail=_opt(c.get("thumbnail")),
        viewer_count=c["viewer_count"] if isinstance(c.get("viewer_count"), int) else None,
        tags=tuple(str(t) for t in tags) if isinstance(tags, list) else (),
    )


def _reward(r: Any) -> Reward | None:
    if not isinstance(r, dict) or r.get("id") is None:
        return None
    return Reward(
        id=str(r["id"]),
        title=_s(r.get("title")),
        cost=_int(r.get("cost")),
        description=_s(r.get("description")),
        background_color=_opt(r.get("background_color")),
        is_enabled=r.get("is_enabled", True) is not False,
        is_paused=r.get("is_paused") is True,
        is_user_input_required=r.get("is_user_input_required") is True,
        should_redemptions_skip_request_queue=r.get("should_redemptions_skip_request_queue") is True,
        raw=r,
    )


def _redemption(r: Any, reward_id: str | None = None) -> Redemption | None:
    if not isinstance(r, dict) or r.get("id") is None:
        return None
    redeemer = r.get("redeemer")
    uid = redeemer.get("user_id") if isinstance(redeemer, dict) else r.get("user_id")
    return Redemption(
        id=str(r["id"]),
        status=_s(r.get("status"), "pending"),
        redeemer_user_id=uid if isinstance(uid, int) else None,
        user_input=_opt(r.get("user_input")),
        redeemed_at=_opt(r.get("redeemed_at")),
        reward_id=reward_id,
        raw=r,
    )


class KickApi:
    """Thin, typed wrapper over Kick's official public API. Every method is a coroutine."""

    def __init__(
        self,
        *,
        base_url: str = KICK_PUBLIC_API,
        tokens: TokenSource | None = None,
        timeout: float | None = None,
        max_retries: int | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._source = tokens
        self._timeout = timeout
        self._retries = max_retries
        self._http = http_client
        self._id_cache: BoundedDict[str, int] = BoundedDict(5000)

    @property
    def has_token(self) -> bool:
        return self._source is not None and self._source != ""

    # ------------------------------------------------------------------ tokens

    async def _current_token(self) -> str | None:
        s = self._source
        try:
            if isinstance(s, str):
                return s or None
            if callable(s):
                r = s()
                return (await r if inspect.isawaitable(r) else r) or None
            if s is not None:
                r = s.get_access_token()
                return (await r if inspect.isawaitable(r) else r) or None
        except AuthError:
            raise
        except Exception as e:
            raise AuthError(
                f"Could not get an access token: {to_error(e)}", cause=e, code="TOKEN_PROVIDER_FAILED"
            ) from e
        return None

    async def _refreshed_token(self) -> str | None:
        s = self._source
        try:
            if callable(s) and not hasattr(s, "get_access_token"):
                r = s()
                return (await r if inspect.isawaitable(r) else r) or None
            refresh = getattr(s, "refresh", None)
            if callable(refresh):
                r = refresh()
                return (await r if inspect.isawaitable(r) else r) or None
        except Exception:
            return None
        return None

    async def _authed(
        self,
        method: str,
        path: str,
        *,
        what: str,
        scope: str | None = None,
        query: dict[str, Any] | None = None,
        json_body: Any = None,
        idempotent: bool = False,
        auth: bool = True,
    ) -> Any:
        token = await self._current_token() if auth else None
        if auth and not token:
            raise AuthError(
                f"Trying to {what} needs an `access_token` (OAuth user token{f' with the {scope} scope' if scope else ''}).",
                code="NO_TOKEN",
            )

        async def run(t: str | None) -> Any:
            res = await kick_request(
                method,
                f"{self.base_url}{path}",
                query=query,
                token=t,
                json_body=json_body,
                what=what,
                scope=scope,
                idempotent=idempotent,
                client=self._http,
                timeout=self._timeout if self._timeout is not None else DEFAULT_HTTP_TIMEOUT,
                retries=self._retries if self._retries is not None else 2,
            )
            return res.data

        try:
            return await run(token)
        except AuthError as e:
            if e.status == 401 and auth:
                fresh = await self._refreshed_token()
                if fresh and fresh != token:
                    return await run(fresh)
            raise

    # ------------------------------------------------------------------ chat

    async def say(
        self, *, content: str, broadcaster_user_id: int | None = None, reply_to: str | None = None, as_bot: bool = False
    ) -> tuple[bool, str]:
        """Sends one message. Callers must keep ``content`` within Kick's limits (see ``split_message``)."""
        if not content.strip():
            raise ValidationError("Cannot send an empty message.")
        if not fits_in_one_message(content):
            raise ValidationError(
                f"Message is too long: Kick allows {MAX_MESSAGE_GRAPHEMES} characters and {MAX_MESSAGE_BYTES} bytes."
            )
        if not as_bot:
            _positive_int(broadcaster_user_id, "broadcaster_user_id")
        body: dict[str, Any] = {"content": content, "type": "bot" if as_bot else "user"}
        if not as_bot:
            body["broadcaster_user_id"] = broadcaster_user_id
        if reply_to:
            body["reply_to_message_id"] = reply_to
        data = await self._authed("POST", "/chat", json_body=body, what="send the chat message", scope="chat:write")
        d = data if isinstance(data, dict) else {}
        return d.get("is_sent", True) is not False, str(d.get("message_id") or "")

    async def delete_message(self, message_id: str) -> None:
        """Deletes one chat message. Needs ``moderation:chat_message:manage``."""
        if not isinstance(message_id, str) or not message_id.strip():
            raise ValidationError("message_id is required.")
        from urllib.parse import quote

        await self._authed(
            "DELETE",
            f"/chat/{quote(message_id.strip(), safe='')}",
            what="delete the message",
            scope="moderation:chat_message:manage",
            idempotent=True,
        )

    # ------------------------------------------------------------------ moderation

    async def ban(
        self, *, broadcaster_user_id: int, user_id: int, duration_minutes: int | None = None, reason: str | None = None
    ) -> None:
        """Permanent ban (no ``duration_minutes``) or timeout (1-10080 minutes). Needs ``moderation:ban``."""
        _positive_int(broadcaster_user_id, "broadcaster_user_id")
        _positive_int(user_id, "user_id")
        if duration_minutes is not None and (
            not isinstance(duration_minutes, int) or not 1 <= duration_minutes <= 10_080
        ):
            raise ValidationError("Timeout duration must be a whole number of minutes between 1 and 10080.")
        body: dict[str, Any] = {"broadcaster_user_id": broadcaster_user_id, "user_id": user_id}
        if duration_minutes is not None:
            body["duration"] = duration_minutes
        if reason and reason.strip():
            body["reason"] = truncate_graphemes(reason.strip(), MAX_BAN_REASON_GRAPHEMES)
        await self._authed(
            "POST", "/moderation/bans", json_body=body, what="time the user out" if duration_minutes is not None else "ban the user",
            scope="moderation:ban", idempotent=True,
        )  # fmt: skip

    async def unban(self, *, broadcaster_user_id: int, user_id: int) -> None:
        """Removes a ban or an active timeout. Needs ``moderation:ban``."""
        _positive_int(broadcaster_user_id, "broadcaster_user_id")
        _positive_int(user_id, "user_id")
        await self._authed(
            "DELETE", "/moderation/bans", json_body={"broadcaster_user_id": broadcaster_user_id, "user_id": user_id},
            what="remove the ban", scope="moderation:ban", idempotent=True,
        )  # fmt: skip

    # ------------------------------------------------------------------ channels & users

    @staticmethod
    def _channel_from(c: dict[str, Any]) -> ChannelInfo | None:
        if not isinstance(c.get("broadcaster_user_id"), int):
            return None
        s = as_dict(c.get("stream"))
        tags = s.get("custom_tags")
        # The stream key / ingest URL in this payload is deliberately NOT exposed.
        return ChannelInfo(
            broadcaster_user_id=c["broadcaster_user_id"],
            slug=_s(c.get("slug")),
            stream_title=_s(c.get("stream_title")),
            description=_s(c.get("channel_description")),
            banner_picture=_opt(c.get("banner_picture")),
            category=_category(c.get("category")),
            stream=StreamInfo(
                is_live=s.get("is_live") is True,
                is_mature=s.get("is_mature") is True,
                language=_opt(s.get("language")),
                start_time=_opt(s.get("start_time")),
                viewer_count=_int(s.get("viewer_count")),
                thumbnail=_opt(s.get("thumbnail")),
                custom_tags=tuple(str(t) for t in tags) if isinstance(tags, list) else (),
            ),
            active_subscribers_count=c.get("active_subscribers_count")
            if isinstance(c.get("active_subscribers_count"), int)
            else None,
            canceled_subscribers_count=c.get("canceled_subscribers_count")
            if isinstance(c.get("canceled_subscribers_count"), int)
            else None,
            active_gifted_subscribers_count=c.get("active_gifted_subscribers_count")
            if isinstance(c.get("active_gifted_subscribers_count"), int)
            else None,
        )

    async def get_channels(self, *, slugs: list[str] | None = None, ids: list[int] | None = None) -> list[ChannelInfo]:
        """Up to 50 channels, by slug or by broadcaster id (not both). No arguments = the token's own channel."""
        if slugs and ids:
            raise ValidationError("Use either slugs or ids, not both.")
        if len(slugs or []) > 50 or len(ids or []) > 50:
            raise ValidationError("At most 50 channels per request.")
        if slugs and any(not s or len(s) > 25 for s in slugs):
            raise ValidationError("Channel slugs must be 1-25 characters.")
        for i in ids or []:
            _positive_int(i, "channel id")
        query: dict[str, Any] = {}
        if slugs:
            query["slug"] = slugs
        if ids:
            query["broadcaster_user_id"] = ids
        data = await self._authed(
            "GET", "/channels", query=query, what="look up channels", scope="channel:read", idempotent=True
        )
        return [
            c
            for raw in (data if isinstance(data, list) else [])
            if isinstance(raw, dict)
            for c in [self._channel_from(raw)]
            if c
        ]

    async def get_channel(self, slug: str) -> ChannelInfo:
        found = await self.get_channels(slugs=[slug])
        if not found:
            raise NotFoundError(f'Channel "{slug}" not found.', 404, "")
        self._id_cache.set(slug, found[0].broadcaster_user_id)
        return found[0]

    async def get_users(self, ids: list[int] | None = None) -> list[UserInfo]:
        """The token's own user (needs ``user:read``) or the given user ids."""
        for i in ids or []:
            _positive_int(i, "user id")
        data = await self._authed(
            "GET",
            "/users",
            query={"id": ids} if ids else None,
            what="look up users",
            scope="user:read",
            idempotent=True,
        )
        return [
            UserInfo(
                user_id=u["user_id"],
                name=_s(u.get("name")),
                email=_opt(u.get("email")),
                profile_picture=_opt(u.get("profile_picture")),
            )
            for u in (data if isinstance(data, list) else [])
            if isinstance(u, dict) and isinstance(u.get("user_id"), int)
        ]

    async def lookup_broadcaster_user_id(self, slug: str) -> int:
        """Slug -> broadcaster user id (cached). Kick user slugs are the channel slugs, so this also finds viewers."""
        cached = self._id_cache.get(slug)
        if cached is not None:
            return cached
        return (await self.get_channel(slug)).broadcaster_user_id

    async def update_channel(self, options: UpdateChannelOptions | None = None, **kwargs: Any) -> None:
        """Changes title, category and/or tags of the token's own channel. Needs ``channel:write``."""
        o = options or UpdateChannelOptions(**kwargs)
        if o.stream_title is None and o.category_id is None and o.custom_tags is None:
            raise ValidationError("update_channel needs at least one of stream_title, category_id, custom_tags.")
        if o.stream_title is not None and not o.stream_title.strip():
            raise ValidationError("stream_title cannot be empty.")
        if o.category_id is not None:
            _positive_int(o.category_id, "category_id")
        if o.custom_tags is not None and len(o.custom_tags) > 10:
            raise ValidationError("At most 10 custom tags.")
        body: dict[str, Any] = {}
        if o.stream_title is not None:
            body["stream_title"] = o.stream_title.strip()
        if o.category_id is not None:
            body["category_id"] = o.category_id
        if o.custom_tags is not None:
            body["custom_tags"] = o.custom_tags
        await self._authed(
            "PATCH", "/channels", json_body=body, what="update the channel", scope="channel:write", idempotent=True
        )

    async def introspect(self) -> TokenInfo:
        """Is this token alive, and which scopes does it carry?"""
        data = await self._authed("POST", "/token/introspect", what="introspect the token", idempotent=True)
        d = data if isinstance(data, dict) else {}
        try:
            exp = float(d.get("exp"))  # type: ignore[arg-type]
        except (TypeError, ValueError):
            exp = 0.0
        return TokenInfo(
            active=d.get("active") is True,
            client_id=_opt(d.get("client_id")),
            expires_at=exp if exp > 0 else None,
            scopes=tuple(d["scope"].split()) if isinstance(d.get("scope"), str) else (),
            token_type=_opt(d.get("token_type")),
        )

    # ------------------------------------------------------------------ categories & livestreams

    async def search_categories(self, query: str) -> list[Category]:
        """Search categories by name."""
        if not query.strip():
            raise ValidationError("Search text is empty.")
        data = await self._authed(
            "GET", "/categories", query={"q": query.strip()}, what="search categories", idempotent=True
        )
        return [c for raw in (data if isinstance(data, list) else []) for c in [_category(raw)] if c]

    async def get_category(self, category_id: int) -> Category:
        _positive_int(category_id, "category_id")
        data = await self._authed("GET", f"/categories/{category_id}", what="look up the category", idempotent=True)
        c = _category(data[0] if isinstance(data, list) and data else data)
        if not c:
            raise NotFoundError(f"Category {category_id} not found.", 404, "")
        return c

    async def get_livestreams(
        self,
        *,
        broadcaster_user_ids: list[int] | None = None,
        category_id: int | None = None,
        language: str | None = None,
        limit: int | None = None,
        sort: str | None = None,
    ) -> list[Livestream]:
        """Live streams, filtered by broadcaster, category, language; ``sort`` is ``viewer_count`` or ``started_at``."""
        if limit is not None and not 1 <= limit <= 100:
            raise ValidationError("limit must be between 1 and 100.")
        if sort is not None and sort not in ("viewer_count", "started_at"):
            raise ValidationError('sort must be "viewer_count" or "started_at".')
        query: dict[str, Any] = {}
        if broadcaster_user_ids:
            query["broadcaster_user_id"] = broadcaster_user_ids
        if category_id is not None:
            query["category_id"] = _positive_int(category_id, "category_id")
        if language:
            query["language"] = language
        if limit is not None:
            query["limit"] = limit
        if sort:
            query["sort"] = sort
        data = await self._authed("GET", "/livestreams", query=query, what="list livestreams", idempotent=True)
        out: list[Livestream] = []
        for s in data if isinstance(data, list) else []:
            if not isinstance(s, dict) or not isinstance(s.get("broadcaster_user_id"), int):
                continue
            tags = s.get("custom_tags")
            out.append(
                Livestream(
                    broadcaster_user_id=s["broadcaster_user_id"],
                    slug=_s(s.get("slug")),
                    stream_title=_s(s.get("stream_title")),
                    viewer_count=_int(s.get("viewer_count")),
                    language=_opt(s.get("language")),
                    has_mature_content=s.get("has_mature_content") is True,
                    started_at=_opt(s.get("started_at")),
                    thumbnail=_opt(s.get("thumbnail")),
                    category=Category(
                        id=s["category_id"],
                        name=_s(s.get("category_name")),
                        thumbnail=_opt(s.get("category_thumbnail")),
                    )
                    if isinstance(s.get("category_id"), int)
                    else None,
                    profile_picture=_opt(s.get("profile_picture")),
                    channel_id=s["channel_id"] if isinstance(s.get("channel_id"), int) else None,
                    tags=tuple(str(t) for t in tags) if isinstance(tags, list) else (),
                )
            )
        return out

    async def get_livestream_stats(self) -> int:
        """Total number of live streams on Kick right now."""
        data = await self._authed("GET", "/livestreams/stats", what="get livestream stats", idempotent=True)
        return _int(data.get("total_count") if isinstance(data, dict) else 0)

    # ------------------------------------------------------------------ kicks

    async def get_kicks_leaderboard(self, top: int | None = None) -> dict[str, list[KicksLeaderboardEntry]]:
        """Kicks gifted leaderboard of the token's channel. Needs ``kicks:read``. Keys: ``lifetime``, ``month``, ``week``."""
        if top is not None and not 1 <= top <= 100:
            raise ValidationError("top must be between 1 and 100.")
        data = await self._authed(
            "GET",
            "/kicks/leaderboard",
            query={"top": top} if top else None,
            what="read the Kicks leaderboard",
            scope="kicks:read",
            idempotent=True,
        )
        out: dict[str, list[KicksLeaderboardEntry]] = {}
        for period, rows in (data if isinstance(data, dict) else {}).items():
            if not isinstance(rows, list):
                continue
            out[period] = [
                KicksLeaderboardEntry(
                    user_id=r["user_id"] if isinstance(r.get("user_id"), int) else None,
                    username=_s(r.get("username")),
                    gifted_amount=_int(r.get("gifted_amount")),
                    rank=r["rank"] if isinstance(r.get("rank"), int) else None,
                )
                for r in rows
                if isinstance(r, dict)
            ]
        return out

    # ------------------------------------------------------------------ public key & event subscriptions

    async def get_public_key(self) -> str:
        """PEM public key used to verify webhook signatures (no token needed)."""
        data = await self._authed("GET", "/public-key", what="fetch Kick's public key", idempotent=True, auth=False)
        key = data.get("public_key") if isinstance(data, dict) else data
        if not isinstance(key, str) or "BEGIN" not in key:
            raise ValidationError("Kick did not return a PEM public key.")
        return key

    async def list_event_subscriptions(self) -> list[EventSubscription]:
        """Webhook event subscriptions of this app/user. Needs ``events:subscribe``."""
        data = await self._authed(
            "GET", "/events/subscriptions", what="list event subscriptions", scope="events:subscribe", idempotent=True
        )
        return [
            EventSubscription(
                id=str(s["id"]),
                event=_s(s.get("event")),
                version=_int(s.get("version"), 1),
                broadcaster_user_id=s["broadcaster_user_id"] if isinstance(s.get("broadcaster_user_id"), int) else None,
                method=_s(s.get("method"), "webhook"),
                app_id=_opt(s.get("app_id")),
                created_at=_opt(s.get("created_at")),
                updated_at=_opt(s.get("updated_at")),
            )
            for s in (data if isinstance(data, list) else [])
            if isinstance(s, dict) and s.get("id") is not None
        ]

    async def subscribe_events(
        self, events: list[tuple[str, int]] | list[str], *, broadcaster_user_id: int | None = None
    ) -> list[SubscribeResult]:
        """Subscribes to webhook events: ``["chat.message.sent", ("channel.followed", 1)]``. Needs ``events:subscribe``."""
        if not events:
            raise ValidationError("subscribe_events needs at least one event.")
        items = [{"name": e, "version": 1} if isinstance(e, str) else {"name": e[0], "version": e[1]} for e in events]
        body: dict[str, Any] = {"events": items, "method": "webhook"}
        if broadcaster_user_id is not None:
            body["broadcaster_user_id"] = _positive_int(broadcaster_user_id, "broadcaster_user_id")
        data = await self._authed(
            "POST", "/events/subscriptions", json_body=body, what="subscribe to events", scope="events:subscribe"
        )
        return [
            SubscribeResult(
                name=_s(r.get("name")),
                version=_int(r.get("version"), 1),
                subscription_id=_opt(r.get("subscription_id")),
                error=_opt(r.get("error")),
            )
            for r in (data if isinstance(data, list) else [])
            if isinstance(r, dict)
        ]

    async def unsubscribe_events(self, subscription_ids: list[str]) -> None:
        if not subscription_ids:
            raise ValidationError("unsubscribe_events needs at least one subscription id.")
        await self._authed(
            "DELETE",
            "/events/subscriptions",
            query={"id": subscription_ids},
            what="remove event subscriptions",
            scope="events:subscribe",
            idempotent=True,
        )

    # ------------------------------------------------------------------ channel rewards

    async def list_rewards(self) -> list[Reward]:
        data = await self._authed(
            "GET", "/channels/rewards", what="list channel rewards", scope="channel:rewards:read", idempotent=True
        )
        return [r for raw in (data if isinstance(data, list) else []) for r in [_reward(raw)] if r]

    async def create_reward(
        self,
        *,
        title: str,
        cost: int,
        description: str = "",
        background_color: str | None = None,
        is_enabled: bool | None = None,
        is_user_input_required: bool = False,
        should_redemptions_skip_request_queue: bool = False,
    ) -> Reward:
        if not title.strip() or len(title) > 50:
            raise ValidationError("Reward title must be 1-50 characters.")
        _positive_int(cost, "cost")
        body: dict[str, Any] = {
            "title": title.strip(),
            "cost": cost,
            "description": description,
            "is_user_input_required": is_user_input_required,
            "should_redemptions_skip_request_queue": should_redemptions_skip_request_queue,
        }
        if background_color:
            body["background_color"] = background_color
        if is_enabled is not None:
            body["is_enabled"] = is_enabled
        data = await self._authed(
            "POST", "/channels/rewards", json_body=body, what="create the reward", scope="channel:rewards:write"
        )
        r = _reward(data)
        if r is None:
            raise ValidationError("Kick did not return the created reward.")
        return r

    async def update_reward(self, reward_id: str, **fields: Any) -> Reward | None:
        """Update any of: title, cost, description, background_color, is_enabled, is_paused, is_user_input_required,
        should_redemptions_skip_request_queue."""
        allowed = {
            "title",
            "cost",
            "description",
            "background_color",
            "is_enabled",
            "is_paused",
            "is_user_input_required",
            "should_redemptions_skip_request_queue",
        }
        unknown = set(fields) - allowed
        if unknown:
            raise ValidationError(f"Unknown reward fields: {', '.join(sorted(unknown))}.")
        if not fields:
            raise ValidationError("update_reward needs at least one field.")
        data = await self._authed(
            "PATCH",
            f"/channels/rewards/{reward_id}",
            json_body=fields,
            what="update the reward",
            scope="channel:rewards:write",
            idempotent=True,
        )
        return _reward(data)

    async def delete_reward(self, reward_id: str) -> None:
        await self._authed(
            "DELETE",
            f"/channels/rewards/{reward_id}",
            what="delete the reward",
            scope="channel:rewards:write",
            idempotent=True,
        )

    async def list_redemptions(
        self, *, reward_id: str | None = None, status: str | None = None, cursor: str | None = None
    ) -> list[RedemptionsPage]:
        """Redemptions grouped by reward. ``status`` is ``pending``, ``accepted`` or ``rejected``."""
        if status is not None and status not in ("pending", "accepted", "rejected"):
            raise ValidationError('status must be "pending", "accepted" or "rejected".')
        query = {"reward_id": reward_id, "status": status, "cursor": cursor}
        data = await self._authed(
            "GET", "/channels/rewards/redemptions", query={k: v for k, v in query.items() if v}, what="list reward redemptions",
            scope="channel:rewards:read", idempotent=True,
        )  # fmt: skip
        pages: list[RedemptionsPage] = []
        for group in data if isinstance(data, list) else []:
            if not isinstance(group, dict):
                continue
            reward = _reward(group.get("reward"))
            rid = reward.id if reward else None
            reds = tuple(r for raw in (group.get("redemptions") or []) for r in [_redemption(raw, rid)] if r)
            pages.append(RedemptionsPage(reward=reward, redemptions=reds))
        return pages

    async def _manage_redemptions(self, action: str, ids: list[str]) -> dict[str, list[str]]:
        if not 1 <= len(ids) <= 25:
            raise ValidationError("Provide between 1 and 25 redemption ids.")
        data = await self._authed(
            "POST",
            f"/channels/rewards/redemptions/{action}",
            json_body={"ids": ids},
            what=f"{action} the redemptions",
            scope="channel:rewards:write",
        )
        failed = [
            str(r.get("id"))
            for r in (data if isinstance(data, list) else [])
            if isinstance(r, dict) and r.get("failed_reason")
        ]
        return {"failed": failed, "ok": [i for i in ids if i not in failed]}

    async def accept_redemptions(self, ids: list[str]) -> dict[str, list[str]]:
        return await self._manage_redemptions("accept", ids)

    async def reject_redemptions(self, ids: list[str]) -> dict[str, list[str]]:
        return await self._manage_redemptions("reject", ids)
