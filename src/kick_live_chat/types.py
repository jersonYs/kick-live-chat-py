"""Typed payloads of every event the client emits, plus small shared value types."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import TYPE_CHECKING, Any, Union

if TYPE_CHECKING:
    from .message import ChatMessage

_DC = dict(frozen=True, slots=True, kw_only=True)


@dataclass(**_DC)
class PusherFrame:
    """A decoded Pusher frame. ``data`` is usually a JSON string."""

    event: str
    data: Any = None
    channel: str | None = None


@dataclass(**_DC)
class Badge:
    type: str
    text: str = ""
    count: int | None = None


@dataclass(**_DC)
class Sender:
    id: int
    username: str
    slug: str
    badges: tuple[Badge, ...] = ()
    color: str | None = None


@dataclass(**_DC)
class Emote:
    id: str
    name: str
    #: Start index of the ``[emote:id:name]`` token inside ``content``.
    start: int
    #: End index (exclusive).
    end: int
    url: str


@dataclass(**_DC)
class ReplyInfo:
    original_message_id: str | None = None
    original_sender_id: int | None = None
    original_sender_username: str | None = None
    original_message_content: str | None = None


@dataclass(**_DC)
class UserRef:
    id: int
    username: str
    slug: str | None = None


@dataclass(**_DC)
class ChannelContext:
    #: Normalized channel slug.
    channel: str
    chatroom_id: int


# ---------------------------------------------------------------------------------- events


@dataclass(**_DC)
class MessageDeletedEvent(ChannelContext):
    message_id: str
    #: True when Kick's own AI moderation removed it (when Kick reports it).
    ai_moderated: bool | None = None
    violated_rules: tuple[str, ...] | None = None


@dataclass(**_DC)
class BanEvent(ChannelContext):
    user: UserRef
    permanent: bool
    banned_by: UserRef | None = None
    #: Only set for timeouts.
    expires_at: datetime | None = None


@dataclass(**_DC)
class UnbanEvent(ChannelContext):
    user: UserRef
    unbanned_by: UserRef | None = None


@dataclass(**_DC)
class SubscriptionEvent(ChannelContext):
    username: str
    months: int


@dataclass(**_DC)
class GiftedSubscriptionsEvent(ChannelContext):
    gifter: str
    recipients: tuple[str, ...]
    #: Lifetime gifted total of the gifter, when Kick sends it.
    gifter_total: int | None = None


@dataclass(**_DC)
class LuckyGifteesEvent(ChannelContext):
    """Randomly chosen winners of a gifted-subscription drop."""

    gifter: str
    recipients: tuple[str, ...]


@dataclass(**_DC)
class ChatSetting:
    enabled: bool = False
    #: Meaning depends on the setting: seconds for slow mode, minutes for followers-only / account age...
    value: int | None = None


@dataclass(**_DC)
class ChatState:
    """Chat modes of a channel, kept merged and up to date by the client."""

    slow_mode: ChatSetting = field(default_factory=ChatSetting)  # value = seconds between messages
    followers_only: ChatSetting = field(default_factory=ChatSetting)  # value = minimum follow minutes
    subscribers_only: ChatSetting = field(default_factory=ChatSetting)
    emotes_only: ChatSetting = field(default_factory=ChatSetting)
    bot_protection: ChatSetting = field(default_factory=ChatSetting)  # value = remaining seconds
    account_age: ChatSetting = field(default_factory=ChatSetting)  # value = minimum account minutes


@dataclass(**_DC)
class ChatroomUpdatedEvent(ChannelContext):
    #: Raw chatroom settings as Kick sent them.
    settings: dict[str, Any]
    #: The same settings, normalized and merged with what was known before.
    state: ChatState


@dataclass(**_DC)
class ChatClearedEvent(ChannelContext):
    pass


@dataclass(**_DC)
class MessagePinnedEvent(ChannelContext):
    message: ChatMessage
    #: Seconds the pin stays up, when Kick says so.
    duration_seconds: int | None = None
    pinned_by: UserRef | None = None


@dataclass(**_DC)
class MessageUnpinnedEvent(ChannelContext):
    pass


@dataclass(**_DC)
class RewardRedeemedEvent(ChannelContext):
    reward_title: str
    username: str
    user_id: int | None = None
    user_input: str | None = None


@dataclass(**_DC)
class LiveEvent(ChannelContext):
    title: str | None = None
    started_at: datetime | None = None


@dataclass(**_DC)
class OfflineEvent(ChannelContext):
    pass


@dataclass(**_DC)
class KicksGiftedEvent(ChannelContext):
    """Someone sent Kicks (Kick's paid chat gifts) to the streamer."""

    sender: UserRef
    amount: int
    gift_name: str = ""
    gift_id: str | None = None
    gift_type: str | None = None
    tier: str | None = None
    #: The text the sender attached (what a TTS alert would read out).
    message: str = ""
    pinned_seconds: int | None = None
    sender_color: str | None = None


@dataclass(**_DC)
class HostEvent(ChannelContext):
    """Another channel raided / hosted this one."""

    host_username: str
    viewers: int = 0
    message: str = ""


@dataclass(**_DC)
class PollOption:
    id: int | None
    label: str
    votes: int = 0


@dataclass(**_DC)
class PollEvent(ChannelContext):
    title: str
    options: tuple[PollOption, ...]
    duration: int | None = None
    remaining: int | None = None


@dataclass(**_DC)
class PollDeletedEvent(ChannelContext):
    pass


@dataclass(**_DC)
class FollowersUpdatedEvent(ChannelContext):
    followers_count: int | None = None
    username: str | None = None
    followed: bool | None = None


# ---------------------------------------------------------------------------------- moderation

#: Who to act on: a user id, a username/slug (looked up), or anything with an ``id`` / ``sender.id``.
UserTarget = Union[int, str, Any]  # noqa: UP007


@dataclass(**_DC)
class ModerationResult:
    action: str  # "ban" | "timeout" | "unban" | "delete"
    channel: str
    broadcaster_user_id: int
    user_id: int | None = None
    message_id: str | None = None
    duration_minutes: int | None = None
    reason: str | None = None


@dataclass(slots=True, kw_only=True)
class PurgeResult:
    channel: str
    user_id: int
    #: Messages found in the local cache for that user.
    attempted: int
    deleted: int = 0
    #: Already gone (404).
    already_gone: int = 0
    failed: list[tuple[str, Exception]] = field(default_factory=list)


@dataclass(**_DC)
class KnownUser:
    """What the client has learned about someone from chat."""

    id: int
    username: str
    slug: str
    badges: tuple[Badge, ...]
    last_seen: datetime
