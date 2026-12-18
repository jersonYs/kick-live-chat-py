from __future__ import annotations

from dataclasses import replace
from typing import Any

from .types import ChatSetting, ChatState
from .util import as_dict


def default_chat_state() -> ChatState:
    return ChatState()


def _num(v: Any) -> int | None:
    if isinstance(v, bool):
        return None
    if isinstance(v, (int, float)) and v == v and v not in (float("inf"), float("-inf")):
        return int(v)
    return None


def _setting(src: Any, value_key: str | None) -> ChatSetting | None:
    if not isinstance(src, dict):
        return None
    enabled = src.get("enabled") is True
    value = _num(src.get(value_key)) if (enabled and value_key) else None
    return ChatSetting(enabled=enabled, value=value)


def merge_chat_state(prev: ChatState | None, raw: dict[str, Any]) -> ChatState:
    """Merges a (possibly partial) ``ChatroomUpdatedEvent`` payload into the previous state.

    Only the sections present in the payload change, so a partial update never resets other settings.
    """
    state = prev or default_chat_state()
    d: dict[str, Any] = as_dict(raw.get("chatroom")) or raw
    changes: dict[str, ChatSetting] = {}
    for attr, key, value_key in (
        ("slow_mode", "slow_mode", "message_interval"),
        ("followers_only", "followers_mode", "min_duration"),
        ("subscribers_only", "subscribers_mode", None),
        ("emotes_only", "emotes_mode", None),
        ("bot_protection", "advanced_bot_protection", "remaining_time"),
        ("account_age", "account_age", "min_duration"),
    ):
        s = _setting(d.get(key), value_key)
        if s is not None:
            changes[attr] = s
    return replace(state, **changes)
