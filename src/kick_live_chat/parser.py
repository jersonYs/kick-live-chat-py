"""Turns Pusher frames into typed events. Every payload is parsed defensively: Kick documents none of them."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from .chat_state import merge_chat_state
from .message import ChatMessage
from .types import (
    BanEvent,
    ChatClearedEvent,
    ChatroomUpdatedEvent,
    ChatState,
    FollowersUpdatedEvent,
    GiftedSubscriptionsEvent,
    HostEvent,
    KicksGiftedEvent,
    LiveEvent,
    LuckyGifteesEvent,
    MessageDeletedEvent,
    MessagePinnedEvent,
    MessageUnpinnedEvent,
    OfflineEvent,
    PollDeletedEvent,
    PollEvent,
    PollOption,
    PusherFrame,
    RewardRedeemedEvent,
    SubscriptionEvent,
    UnbanEvent,
    UserRef,
)
from .util import as_dict


@dataclass(frozen=True, slots=True)
class ParsedEvent:
    """``kind`` is the name the client emits (``"message"``, ``"ban"``, ``"kicks_gifted"``...)."""

    kind: str
    payload: Any = None


UNKNOWN = ParsedEvent("unknown")


def parse_frame(raw: str | bytes) -> PusherFrame | None:
    try:
        o = json.loads(raw)
    except (ValueError, TypeError):
        return None
    if isinstance(o, dict) and isinstance(o.get("event"), str):
        return PusherFrame(
            event=o["event"],
            channel=o["channel"] if isinstance(o.get("channel"), str) else None,
            data=o.get("data"),
        )
    return None


def decode_data(data: Any) -> dict[str, Any] | None:
    """Pusher sends ``data`` as a JSON string; some mocks/tools send an object."""
    if isinstance(data, (str, bytes)):
        try:
            v = json.loads(data)
        except ValueError:
            return None
        return v if isinstance(v, dict) else None
    return data if isinstance(data, dict) else None


def short_event_name(event: str) -> str:
    """``App\\Events\\ChatMessageEvent`` -> ``ChatMessageEvent`` (resilient to namespace changes)."""
    i = max(event.rfind("\\"), event.rfind("."))
    return event[i + 1 :] if i >= 0 else event


def _num(v: Any) -> float | None:
    if isinstance(v, bool) or v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if f == f and f not in (float("inf"), float("-inf")) else None


def _int(v: Any, default: int = 0) -> int:
    n = _num(v)
    return int(n) if n is not None else default


def _user_ref(u: Any) -> UserRef | None:
    if not isinstance(u, dict):
        return None
    return UserRef(
        id=_int(u.get("id")), username=str(u.get("username") or ""), slug=str(u["slug"]) if u.get("slug") else None
    )


def _as_list(v: Any) -> list[Any]:
    return v if isinstance(v, list) else []


def _date(v: Any) -> datetime | None:
    if isinstance(v, (int, float)) and not isinstance(v, bool):
        try:
            return datetime.fromtimestamp(v / 1000 if v > 1e11 else v, tz=timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    if isinstance(v, str) and v:
        try:
            dt = datetime.fromisoformat(v.replace("Z", "+00:00"))
        except ValueError:
            try:
                dt = datetime.strptime(v, "%Y-%m-%d %H:%M:%S")
            except ValueError:
                return None
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    return None


def parse_event(
    frame: PusherFrame, channel: str, chatroom_id: int, previous_state: ChatState | None = None
) -> ParsedEvent:
    d = decode_data(frame.data)
    if d is None:
        return UNKNOWN
    ctx: dict[str, Any] = {"channel": channel, "chatroom_id": chatroom_id}
    name = short_event_name(frame.event)

    if name == "ChatMessageEvent":
        return ParsedEvent("message", ChatMessage(d, channel, chatroom_id))

    if name == "MessageDeletedEvent":
        inner = d.get("message")
        message_id = inner.get("id") if isinstance(inner, dict) and inner.get("id") is not None else d.get("id")
        if message_id is None:
            return UNKNOWN
        rules = d.get("violatedRules")
        return ParsedEvent(
            "message_deleted",
            MessageDeletedEvent(
                **ctx,
                message_id=str(message_id),
                ai_moderated=d["aiModerated"] if isinstance(d.get("aiModerated"), bool) else None,
                violated_rules=tuple(str(r) for r in rules) if isinstance(rules, list) else None,
            ),
        )

    if name == "UserBannedEvent":
        user = _user_ref(d.get("user"))
        if user is None:
            return UNKNOWN
        expires = _date(d.get("expires_at"))
        return ParsedEvent(
            "ban",
            BanEvent(
                **ctx,
                user=user,
                banned_by=_user_ref(d.get("banned_by")),
                permanent=d["permanent"] if isinstance(d.get("permanent"), bool) else expires is None,
                expires_at=expires,
            ),
        )

    if name == "UserUnbannedEvent":
        user = _user_ref(d.get("user"))
        if user is None:
            return UNKNOWN
        return ParsedEvent("unban", UnbanEvent(**ctx, user=user, unbanned_by=_user_ref(d.get("unbanned_by"))))

    if name == "SubscriptionEvent":
        return ParsedEvent(
            "subscription",
            SubscriptionEvent(**ctx, username=str(d.get("username") or ""), months=_int(d.get("months"), 1)),
        )

    if name == "GiftedSubscriptionsEvent":
        gifted = d.get("gifted_usernames")
        total = _num(d.get("gifter_total"))
        return ParsedEvent(
            "gifted_subscriptions",
            GiftedSubscriptionsEvent(
                **ctx,
                gifter=str(d.get("gifter_username") or ""),
                recipients=tuple(str(g) for g in gifted) if isinstance(gifted, list) else (),
                gifter_total=int(total) if total is not None else None,
            ),
        )

    if name == "LuckyUsersWhoGotGiftSubscriptionsEvent":
        users = d.get("usernames")
        return ParsedEvent(
            "lucky_giftees",
            LuckyGifteesEvent(
                **ctx,
                gifter=str(d.get("gifter_username") or d.get("gifter") or ""),
                recipients=tuple(str(u) for u in users) if isinstance(users, list) else (),
            ),
        )

    if name == "ChatroomUpdatedEvent":
        return ParsedEvent(
            "chatroom_updated", ChatroomUpdatedEvent(**ctx, settings=d, state=merge_chat_state(previous_state, d))
        )

    if name == "ChatroomClearEvent":
        return ParsedEvent("chat_cleared", ChatClearedEvent(**ctx))

    if name == "PinnedMessageCreatedEvent":
        m = d.get("message")
        if not isinstance(m, dict):
            return UNKNOWN
        seconds = _num(d.get("duration"))
        return ParsedEvent(
            "message_pinned",
            MessagePinnedEvent(
                **ctx,
                message=ChatMessage(m, channel, chatroom_id),
                duration_seconds=int(seconds) if seconds and seconds > 0 else None,
                pinned_by=_user_ref(d.get("pinned_by") or d.get("pinnedBy")),
            ),
        )

    if name == "PinnedMessageDeletedEvent":
        return ParsedEvent("message_unpinned", MessageUnpinnedEvent(**ctx))

    if name == "RewardRedeemedEvent":
        uid = _num(d.get("user_id"))
        return ParsedEvent(
            "reward_redeemed",
            RewardRedeemedEvent(
                **ctx,
                reward_title=str(d.get("reward_title") or d.get("rewardTitle") or ""),
                username=str(d.get("username") or ""),
                user_id=int(uid) if uid is not None else None,
                user_input=str(d["user_input"]) if d.get("user_input") else None,
            ),
        )

    if name == "StreamerIsLive":
        ls = as_dict(d.get("livestream"))
        return ParsedEvent(
            "live",
            LiveEvent(
                **ctx,
                title=str(ls["session_title"]) if ls.get("session_title") else None,
                started_at=_date(ls.get("created_at") or ls.get("started_at")),
            ),
        )

    if name == "StopStreamBroadcast":
        return ParsedEvent("offline", OfflineEvent(**ctx))

    if name in ("KicksGifted", "KicksGiftedEvent"):
        sender = as_dict(d.get("sender"))
        gift = as_dict(d.get("gift"))
        pinned = _num(gift.get("pinned_time"))
        return ParsedEvent(
            "kicks_gifted",
            KicksGiftedEvent(
                **ctx,
                sender=UserRef(id=_int(sender.get("id")), username=str(sender.get("username") or "")),
                sender_color=str(sender["username_color"]) if sender.get("username_color") else None,
                amount=_int(gift.get("amount")),
                gift_name=str(gift.get("name") or ""),
                gift_id=str(gift["gift_id"]) if gift.get("gift_id") else None,
                gift_type=str(gift["type"]) if gift.get("type") else None,
                tier=str(gift["tier"]) if gift.get("tier") else None,
                message=str(d.get("message") or ""),
                pinned_seconds=int(pinned) if pinned else None,
            ),
        )

    if name == "StreamHostEvent":
        return ParsedEvent(
            "host",
            HostEvent(
                **ctx,
                host_username=str(d.get("host_username") or ""),
                viewers=_int(d.get("number_viewers")),
                message=str(d.get("optional_message") or ""),
            ),
        )

    if name == "PollUpdateEvent":
        poll: dict[str, Any] = as_dict(d.get("poll")) or d
        options = tuple(
            PollOption(
                id=_int(o.get("id"), -1) if o.get("id") is not None else None,
                label=str(o.get("label") or ""),
                votes=_int(o.get("votes")),
            )
            for o in _as_list(poll.get("options"))
            if isinstance(o, dict)
        )
        return ParsedEvent(
            "poll_updated",
            PollEvent(
                **ctx,
                title=str(poll.get("title") or ""),
                options=options,
                duration=_int(poll["duration"]) if _num(poll.get("duration")) is not None else None,
                remaining=_int(poll["remaining"]) if _num(poll.get("remaining")) is not None else None,
            ),
        )

    if name == "PollDeleteEvent":
        return ParsedEvent("poll_deleted", PollDeletedEvent(**ctx))

    if name == "FollowersUpdated":
        count = _num(d.get("followersCount", d.get("followers_count")))
        return ParsedEvent(
            "followers_updated",
            FollowersUpdatedEvent(
                **ctx,
                followers_count=int(count) if count is not None else None,
                username=str(d["username"]) if d.get("username") else None,
                followed=d["followed"] if isinstance(d.get("followed"), bool) else None,
            ),
        )

    return UNKNOWN
