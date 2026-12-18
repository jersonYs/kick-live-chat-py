from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from .types import Badge, Emote, ReplyInfo, Sender
from .util import as_dict

if TYPE_CHECKING:
    from .api import SayResult
    from .types import ModerationResult

EMOTE_RE = re.compile(r"\[emote:(\d+):([^\]]*)\]")
_MENTION_RE = re.compile(r"(?<![\w@])@([\w-]{1,25})")


def emote_url(emote_id: str | int) -> str:
    return f"https://files.kick.com/emotes/{emote_id}/fullsize"


def extract_emotes(content: str) -> list[Emote]:
    return [
        Emote(id=m.group(1), name=m.group(2), start=m.start(), end=m.end(), url=emote_url(m.group(1)))
        for m in EMOTE_RE.finditer(content)
    ]


@dataclass(frozen=True, slots=True)
class ParsedCommand:
    """``!timeout bob 5m`` -> ``ParsedCommand(name="timeout", args=["bob", "5m"], rest="bob 5m")``."""

    name: str
    args: list[str]
    rest: str


def _parse_dt(value: Any) -> datetime:
    if isinstance(value, str) and value:
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
            return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
        except ValueError:
            pass
    return datetime.now(timezone.utc)


def _int(value: Any, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


class ChatMessage:
    """One chat message (or reply). Built from Kick's raw ``ChatMessageEvent`` payload."""

    __slots__ = (
        "_client",
        "channel",
        "chatroom_id",
        "content",
        "created_at",
        "emotes",
        "id",
        "raw",
        "replied_to",
        "sender",
        "text",
        "type",
    )

    def __init__(self, raw: dict[str, Any], channel: str, chatroom_id: int) -> None:
        self.raw = raw
        self._client: Any = None
        self.id = str(raw.get("id") or "")
        self.channel = channel
        self.chatroom_id = _int(raw.get("chatroom_id"), chatroom_id) or chatroom_id
        content = raw.get("content")
        #: Message text exactly as Kick sends it (emotes appear as ``[emote:id:name]``).
        self.content: str = content if isinstance(content, str) else ""
        #: Message text with every emote token replaced by its name.
        self.text: str = EMOTE_RE.sub(lambda m: m.group(2), self.content)
        self.type: str = raw["type"] if isinstance(raw.get("type"), str) else "message"
        self.created_at: datetime = _parse_dt(raw.get("created_at"))
        self.emotes: list[Emote] = extract_emotes(self.content)

        sender = as_dict(raw.get("sender"))
        identity = as_dict(sender.get("identity"))
        raw_badges = identity.get("badges")
        badges: list[Badge] = []
        for b in raw_badges if isinstance(raw_badges, list) else []:
            if isinstance(b, dict):
                count = b.get("count")
                badges.append(
                    Badge(
                        type=str(b.get("type") or ""),
                        text=str(b.get("text") or ""),
                        count=count if isinstance(count, int) and not isinstance(count, bool) else None,
                    )
                )
        self.sender = Sender(
            id=_int(sender.get("id")),
            username=sender["username"] if isinstance(sender.get("username"), str) else "",
            slug=sender["slug"] if isinstance(sender.get("slug"), str) else "",
            badges=tuple(badges),
            color=identity.get("color") or None,
        )

        self.replied_to: ReplyInfo | None = None
        md = as_dict(raw.get("metadata"))
        om = md.get("original_message") if isinstance(md.get("original_message"), dict) else None
        osd = md.get("original_sender") if isinstance(md.get("original_sender"), dict) else None
        if om or osd:
            om, osd = om or {}, osd or {}
            self.replied_to = ReplyInfo(
                original_message_id=om.get("id") or None,
                original_message_content=om.get("content") or None,
                original_sender_id=_int(osd["id"]) if osd.get("id") is not None else None,
                original_sender_username=osd.get("username") or None,
            )

    # ------------------------------------------------------------------ derived text

    @property
    def text_without_emotes(self) -> str:
        """Text with emote tokens removed entirely (useful for caps/length checks)."""
        return re.sub(r"\s+", " ", EMOTE_RE.sub("", self.content)).strip()

    @property
    def mentions(self) -> list[str]:
        """``@name`` mentions, lowercased, without the ``@``."""
        return [m.group(1).lower() for m in _MENTION_RE.finditer(self.text)]

    @property
    def is_emote_only(self) -> bool:
        return bool(self.emotes) and self.text_without_emotes == ""

    def parse_command(self, prefix: str = "!") -> ParsedCommand | None:
        """``!ban someone spam`` -> ``ParsedCommand("ban", ["someone", "spam"], "someone spam")``.

        Returns ``None`` when the message does not start with ``prefix`` (default ``!``).
        """
        t = self.text.strip()
        if not prefix or not t.startswith(prefix) or len(t) == len(prefix):
            return None
        body = t[len(prefix) :]
        parts = body.split()
        if not parts:
            return None
        name = parts[0]
        return ParsedCommand(name=name.lower(), args=parts[1:], rest=body[len(name) :].strip())

    # ------------------------------------------------------------------ badges / roles

    def has_badge(self, badge_type: str) -> bool:
        return any(b.type == badge_type for b in self.sender.badges)

    @property
    def is_broadcaster(self) -> bool:
        return self.has_badge("broadcaster")

    @property
    def is_moderator(self) -> bool:
        return self.has_badge("moderator")

    @property
    def is_vip(self) -> bool:
        return self.has_badge("vip")

    @property
    def is_subscriber(self) -> bool:
        return self.has_badge("subscriber")

    @property
    def is_founder(self) -> bool:
        return self.has_badge("founder")

    @property
    def is_og(self) -> bool:
        return self.has_badge("og")

    @property
    def is_verified(self) -> bool:
        return self.has_badge("verified")

    @property
    def is_staff(self) -> bool:
        """Broadcaster or moderator: the people allowed to run moderation commands."""
        return self.is_broadcaster or self.is_moderator

    @property
    def is_reply(self) -> bool:
        return self.replied_to is not None

    @property
    def subscriber_months(self) -> int | None:
        for b in self.sender.badges:
            if b.type == "subscriber":
                return b.count
        return None

    # ------------------------------------------------------------------ actions

    def _bind(self, client: Any) -> ChatMessage:
        self._client = client
        return self

    def _act(self) -> Any:
        if self._client is None:
            raise RuntimeError("This message is not attached to a client (it was created by hand).")
        return self._client

    async def reply(self, text: str) -> SayResult:
        """Answers this message in chat. Needs ``chat:write``."""
        return await self._act().reply(self, text)

    respond = reply

    async def delete(self) -> ModerationResult:
        """Deletes this message. Needs ``moderation:chat_message:manage``."""
        return await self._act().delete_message(self)

    async def timeout(self, duration: int | str, reason: str | None = None) -> ModerationResult:
        """Times the sender out. ``duration`` is minutes or a string like ``"10m"``. Needs ``moderation:ban``."""
        return await self._act().timeout(self.channel, self, duration, reason=reason)

    async def ban(self, reason: str | None = None) -> ModerationResult:
        """Permanently bans the sender. Needs ``moderation:ban``."""
        return await self._act().ban(self.channel, self, reason=reason)

    # ------------------------------------------------------------------ misc

    def to_dict(self) -> dict[str, Any]:
        from .util import to_jsonable

        d: dict[str, Any] = {
            "id": self.id,
            "channel": self.channel,
            "chatroom_id": self.chatroom_id,
            "content": self.content,
            "text": self.text,
            "type": self.type,
            "created_at": self.created_at.isoformat(),
            "sender": to_jsonable(self.sender),
            "emotes": to_jsonable(self.emotes),
        }
        if self.replied_to:
            d["replied_to"] = to_jsonable(self.replied_to)
        return d

    def __repr__(self) -> str:
        return f"<ChatMessage #{self.channel} {self.sender.username}: {self.text!r}>"
