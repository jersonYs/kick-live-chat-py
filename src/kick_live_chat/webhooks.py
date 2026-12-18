"""Kick's official **webhook** events: signature verification, replay protection, typed access and a bridge
that turns them into the same events :class:`~kick_live_chat.ChatClient` emits (so AutoMod, commands and
loggers work on webhook deliveries too).

Verifying signatures needs the ``cryptography`` package: ``pip install "kick-live-chat[webhooks]"``.

Payload shapes follow Kick's public documentation and have only been exercised against sample payloads.
"""

from __future__ import annotations

import base64
import json
import logging
from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from .errors import WebhookError
from .events import EventEmitter
from .message import ChatMessage
from .types import (
    BanEvent,
    GiftedSubscriptionsEvent,
    KicksGiftedEvent,
    LiveEvent,
    OfflineEvent,
    RewardRedeemedEvent,
    SubscriptionEvent,
    UserRef,
)
from .util import as_dict

if TYPE_CHECKING:
    from .api import KickApi
    from .client import ChatClient

_log = logging.getLogger("kick_live_chat.webhooks")

#: Every webhook event Kick offers, with its current version.
WEBHOOK_EVENTS: dict[str, int] = {
    "chat.message.sent": 1,
    "channel.followed": 1,
    "channel.subscription.renewal": 1,
    "channel.subscription.gifts": 1,
    "channel.subscription.new": 1,
    "channel.reward.redemption.updated": 1,
    "livestream.status.updated": 1,
    "livestream.metadata.updated": 1,
    "moderation.banned": 1,
    "kicks.gifted": 1,
}


@dataclass(frozen=True, slots=True, kw_only=True)
class WebhookUser:
    user_id: int
    username: str = ""
    channel_slug: str = ""
    is_verified: bool = False
    is_anonymous: bool = False
    profile_picture: str | None = None
    username_color: str | None = None
    badges: tuple[dict[str, Any], ...] = ()

    @classmethod
    def from_raw(cls, d: Any) -> WebhookUser | None:
        if not isinstance(d, dict):
            return None
        ident = as_dict(d.get("identity"))
        badges = ident.get("badges")
        try:
            uid = int(d.get("user_id") or 0)
        except (TypeError, ValueError):
            uid = 0
        return cls(
            user_id=uid,
            username=str(d.get("username") or ""),
            channel_slug=str(d.get("channel_slug") or ""),
            is_verified=d.get("is_verified") is True,
            is_anonymous=d.get("is_anonymous") is True,
            profile_picture=d.get("profile_picture") or None,
            username_color=ident.get("username_color") or None,
            badges=tuple(b for b in badges if isinstance(b, dict)) if isinstance(badges, list) else (),
        )

    def to_user_ref(self) -> UserRef:
        return UserRef(id=self.user_id, username=self.username, slug=self.channel_slug or None)


#: Payload keys that hold a user, in the order they're tried by :attr:`WebhookEvent.actor`.
_ACTOR_KEYS = ("sender", "follower", "subscriber", "gifter", "redeemer", "banned_user")


@dataclass(slots=True, kw_only=True)
class WebhookEvent:
    type: str
    version: int
    message_id: str
    timestamp: str
    subscription_id: str | None
    data: dict[str, Any]
    received_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))

    def user(self, key: str) -> WebhookUser | None:
        return WebhookUser.from_raw(self.data.get(key))

    @property
    def broadcaster(self) -> WebhookUser | None:
        return self.user("broadcaster")

    @property
    def channel(self) -> str:
        b = self.broadcaster
        return (b.channel_slug or b.username.lower()) if b else ""

    @property
    def actor(self) -> WebhookUser | None:
        """The person who did the thing (sender, follower, subscriber, gifter, redeemer or banned user)."""
        for k in _ACTOR_KEYS:
            u = self.user(k)
            if u:
                return u
        return None

    def to_dict(self) -> dict[str, Any]:
        return {
            "type": self.type,
            "version": self.version,
            "message_id": self.message_id,
            "timestamp": self.timestamp,
            "subscription_id": self.subscription_id,
            "data": self.data,
        }


@dataclass(frozen=True, slots=True)
class WebhookResult:
    status: int
    event: WebhookEvent | None = None
    error: str | None = None
    duplicate: bool = False


# ---------------------------------------------------------------------------------- signatures


def _signed_payload(message_id: str, timestamp: str, body: bytes) -> bytes:
    return f"{message_id}.{timestamp}.".encode() + body


def verify_signature(
    public_key_pem: str | bytes, message_id: str, timestamp: str, body: bytes, signature_b64: str
) -> bool:
    """RSA-PKCS1v15 / SHA-256 over ``"<message id>.<timestamp>.<raw body>"``, as Kick signs deliveries."""
    try:
        from cryptography.exceptions import InvalidSignature
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import padding
    except ImportError as exc:  # pragma: no cover - depends on the environment
        raise WebhookError(
            'Verifying webhooks needs the "cryptography" package: pip install "kick-live-chat[webhooks]"', cause=exc
        ) from exc
    pem = public_key_pem.encode() if isinstance(public_key_pem, str) else public_key_pem
    try:
        key = serialization.load_pem_public_key(pem)
        sig = base64.b64decode(signature_b64, validate=True)
        key.verify(sig, _signed_payload(message_id, timestamp, body), padding.PKCS1v15(), hashes.SHA256())  # type: ignore[call-arg,union-attr,arg-type]
        return True
    except (InvalidSignature, ValueError, TypeError):
        return False


def _parse_timestamp(ts: str) -> float | None:
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00")).timestamp()
    except ValueError:
        try:
            v = float(ts)
            return v / 1000 if v > 1e11 else v
        except ValueError:
            return None


# ---------------------------------------------------------------------------------- receiver


class WebhookReceiver(EventEmitter):
    """Verifies and dispatches webhook deliveries. Framework-agnostic: call :meth:`handle` from FastAPI, aiohttp,
    the bundled ASGI app (:func:`kick_live_chat.server.create_app`), anything.

    Events: one per Kick event type (``"chat.message.sent"``...), plus ``"*"`` for all, and ``error``.

    .. code-block:: python

        receiver = WebhookReceiver(api=client.api)          # fetches Kick's public key on first use

        @receiver.on("channel.followed")
        async def followed(ev):
            print(ev.actor.username, "followed", ev.channel)

        # in your web framework:
        result = await receiver.handle(request.headers, await request.body())
        return Response(status_code=result.status)
    """

    def __init__(
        self,
        *,
        api: KickApi | None = None,
        public_key: str | bytes | None = None,
        verify: bool = True,
        tolerance: float | None = 300.0,
        dedupe_size: int = 2000,
    ) -> None:
        super().__init__()
        if verify and api is None and public_key is None:
            raise WebhookError(
                "WebhookReceiver needs `api` (to fetch Kick's public key) or `public_key`, or verify=False for local tests."
            )
        self.api = api
        self.verify = verify
        self.tolerance = tolerance
        self._key: str | bytes | None = public_key
        self._seen: OrderedDict[str, None] = OrderedDict()
        self._dedupe = dedupe_size

    async def _public_key(self, *, refresh: bool = False) -> str | bytes:
        if self._key is None or refresh:
            if self.api is None:
                assert self._key is not None
                return self._key
            self._key = await self.api.get_public_key()
        return self._key

    async def handle(self, headers: Mapping[str, str], body: bytes) -> WebhookResult:
        """Returns the HTTP status to answer with: 200 ok (also for duplicates), 400 malformed, 401 bad signature."""
        h = {k.lower(): v for k, v in headers.items()}
        mid = h.get("kick-event-message-id", "")
        ts = h.get("kick-event-message-timestamp", "")
        sig = h.get("kick-event-signature", "")
        etype = h.get("kick-event-type", "")
        try:
            version = int(h.get("kick-event-version", "1"))
        except ValueError:
            version = 1
        if not (mid and ts and etype):
            return WebhookResult(400, error="missing Kick-Event-* headers")

        if self.verify:
            if not sig:
                return WebhookResult(401, error="missing signature")
            try:
                ok = verify_signature(await self._public_key(), mid, ts, body, sig)
                if not ok and self.api is not None:  # Kick may have rotated its key: try once with a fresh one
                    ok = verify_signature(await self._public_key(refresh=True), mid, ts, body, sig)
            except WebhookError:
                raise
            except Exception as e:
                self.emit("error", e)
                return WebhookResult(500, error="could not load Kick's public key")
            if not ok:
                return WebhookResult(401, error="invalid signature")
            if self.tolerance is not None:
                t = _parse_timestamp(ts)
                if t is not None and abs(datetime.now(timezone.utc).timestamp() - t) > self.tolerance:
                    return WebhookResult(401, error="timestamp outside tolerance (possible replay)")

        try:
            data = json.loads(body or b"{}")
        except ValueError:
            return WebhookResult(400, error="body is not JSON")
        if not isinstance(data, dict):
            return WebhookResult(400, error="body is not a JSON object")

        if mid in self._seen:
            self._seen.move_to_end(mid)
            return WebhookResult(200, duplicate=True)
        self._seen[mid] = None
        while len(self._seen) > self._dedupe:
            self._seen.popitem(last=False)

        event = WebhookEvent(
            type=etype,
            version=version,
            message_id=mid,
            timestamp=ts,
            subscription_id=h.get("kick-event-subscription-id") or None,
            data=data,
        )
        self.emit(etype, event)
        self.emit("*", event)
        return WebhookResult(200, event=event)

    # ------------------------------------------------------------------ bridge to ChatClient events

    def bridge(self, client: ChatClient) -> WebhookReceiver:
        """Re-emits webhook deliveries on ``client`` as ``message``, ``subscription``, ``kicks_gifted``, ``ban``, ``live``...
        so everything that listens to the client (AutoMod, CommandBot, ChatLogger, timers) works with webhooks too."""
        self.on("*", lambda ev: _bridge_event(client, ev))
        return self


def webhook_chat_to_message(ev: WebhookEvent) -> ChatMessage:
    """Builds a regular :class:`ChatMessage` from a ``chat.message.sent`` delivery."""
    d = ev.data
    s = ev.user("sender")
    replies = d.get("replies_to") if isinstance(d.get("replies_to"), dict) else None
    raw: dict[str, Any] = {
        "id": d.get("message_id") or ev.message_id,
        "chatroom_id": 0,
        "content": d.get("content") or "",
        "type": "reply" if replies else "message",
        "created_at": d.get("created_at") or ev.timestamp,
        "sender": {
            "id": s.user_id if s else 0,
            "username": s.username if s else "",
            "slug": s.channel_slug if s else "",
            "identity": {"color": s.username_color if s else None, "badges": list(s.badges) if s else []},
        },
    }
    if replies:
        rs = WebhookUser.from_raw(replies.get("sender"))
        raw["metadata"] = {
            "original_message": {"id": replies.get("message_id"), "content": replies.get("content")},
            "original_sender": {"id": rs.user_id if rs else None, "username": rs.username if rs else None},
        }
    return ChatMessage(raw, ev.channel, 0)


def _bridge_event(client: ChatClient, ev: WebhookEvent) -> None:
    ch = ev.channel
    ctx: dict[str, Any] = {"channel": ch, "chatroom_id": 0}
    d = ev.data
    actor = ev.actor
    if ev.type == "chat.message.sent":
        client.emit("message", webhook_chat_to_message(ev)._bind(client))
    elif ev.type in ("channel.subscription.new", "channel.subscription.renewal") and actor:
        months = d["duration"] if isinstance(d.get("duration"), int) else 1
        client.emit("subscription", SubscriptionEvent(**ctx, username=actor.username, months=months))
    elif ev.type == "channel.subscription.gifts":
        giftees = [WebhookUser.from_raw(g) for g in d.get("giftees", []) if isinstance(g, dict)]
        gifter = ev.user("gifter")
        client.emit(
            "gifted_subscriptions",
            GiftedSubscriptionsEvent(
                **ctx,
                gifter=gifter.username if gifter else "Anonymous",
                recipients=tuple(g.username for g in giftees if g),
            ),
        )
    elif ev.type == "kicks.gifted" and actor:
        gift = as_dict(d.get("gift"))
        pinned = gift.get("pinned_time_seconds")
        client.emit(
            "kicks_gifted",
            KicksGiftedEvent(
                **ctx, sender=actor.to_user_ref(), sender_color=actor.username_color, amount=int(gift.get("amount") or 0), gift_name=str(gift.get("name") or ""),
                gift_type=gift.get("type"), tier=gift.get("tier"), message=str(gift.get("message") or ""), pinned_seconds=pinned if isinstance(pinned, int) else None,
            ),
        )  # fmt: skip
    elif ev.type == "moderation.banned":
        banned, mod = ev.user("banned_user"), ev.user("moderator")
        meta = as_dict(d.get("metadata"))
        expires = _parse_timestamp(str(meta.get("expires_at"))) if meta.get("expires_at") else None
        if banned:
            client.emit(
                "ban",
                BanEvent(**ctx, user=banned.to_user_ref(), banned_by=mod.to_user_ref() if mod else None, permanent=expires is None,
                         expires_at=datetime.fromtimestamp(expires, tz=timezone.utc) if expires else None),
            )  # fmt: skip
    elif ev.type == "livestream.status.updated":
        if d.get("is_live"):
            started = _parse_timestamp(str(d.get("started_at"))) if d.get("started_at") else None
            client.emit(
                "live",
                LiveEvent(
                    **ctx,
                    title=d.get("title"),
                    started_at=datetime.fromtimestamp(started, tz=timezone.utc) if started else None,
                ),
            )
        else:
            client.emit("offline", OfflineEvent(**ctx))
    elif ev.type == "channel.reward.redemption.updated" and actor:
        reward = as_dict(d.get("reward"))
        client.emit(
            "reward_redeemed",
            RewardRedeemedEvent(
                **ctx,
                reward_title=str(reward.get("title") or ""),
                username=actor.username,
                user_id=actor.user_id,
                user_input=d.get("user_input") or None,
            ),
        )
    # channel.followed / livestream.metadata.updated have no ChatClient equivalent: use receiver.on(...) for those.


async def subscribe_all(
    api: KickApi, broadcaster_user_id: int | None = None, events: list[str] | None = None
) -> list[Any]:
    """Subscribes to every (or the given) webhook event. Your webhook URL is configured in your Kick app settings."""
    names = events or list(WEBHOOK_EVENTS)
    unknown = [n for n in names if n not in WEBHOOK_EVENTS]
    if unknown:
        raise WebhookError(f"Unknown webhook events: {', '.join(unknown)}. Known: {', '.join(WEBHOOK_EVENTS)}.")
    return await api.subscribe_events([(n, WEBHOOK_EVENTS[n]) for n in names], broadcaster_user_id=broadcaster_user_id)
