import json

import pytest

from kick_live_chat import ChatMessage, ValidationError, graphemes, parse_duration, split_message
from kick_live_chat.chat_state import merge_chat_state
from kick_live_chat.constants import normalize_slug, parse_channel_id, parse_chatroom_id
from kick_live_chat.events import EventEmitter
from kick_live_chat.parser import UNKNOWN, parse_event, parse_frame, short_event_name
from kick_live_chat.testing import chat_payload
from kick_live_chat.types import PusherFrame
from kick_live_chat.util import BoundedDict, to_jsonable


# ---------------------------------------------------------------- util
def test_graphemes_counts_emoji_sequences_once():
    assert len(graphemes("a👨‍👩‍👧b")) == 3
    assert len(graphemes("🇪🇨🇺🇸")) == 2
    assert len(graphemes("👍🏽")) == 1
    assert len(graphemes("e\u0301x")) == 2
    assert len(graphemes("1\ufe0f\u20e3")) == 1


def test_split_message_respects_limits_and_prefers_spaces():
    text = " ".join(["palabra"] * 200)
    parts = split_message(text, 50, 2048)
    assert len(parts) > 1
    assert all(len(graphemes(p)) <= 50 for p in parts)
    assert " ".join(parts).split() == text.split()  # nothing lost, no word cut in half


def test_split_message_byte_limit():
    parts = split_message("ñ" * 100, 500, 40)
    assert all(len(p.encode()) <= 40 for p in parts)
    assert "".join(parts) == "ñ" * 100


@pytest.mark.parametrize(
    ("value", "minutes"),
    [(10, 10), ("30s", 1), ("10m", 10), ("2h", 120), ("1d", 1440), ("1w", 10080), ("90", 90), (" 5 min ", 5)],
)
def test_parse_duration(value, minutes):
    assert parse_duration(value) == minutes


@pytest.mark.parametrize("bad", [0, -1, "abc", "10x", 10081, float("inf"), True, "0s"])
def test_parse_duration_rejects(bad):
    with pytest.raises(ValidationError):
        parse_duration(bad)


def test_bounded_dict_evicts_oldest():
    d: BoundedDict[str, int] = BoundedDict(2)
    d.set("a", 1)
    d.set("b", 2)
    d.set("a", 3)  # refresh a
    d.set("c", 4)
    assert "b" not in d and d.get("a") == 3 and d.get("c") == 4


def test_constants_helpers():
    assert normalize_slug("#Some_User ") == "some-user"
    assert parse_chatroom_id("chatrooms.55.v2") == 55
    assert parse_channel_id("channel.9") == 9 and parse_channel_id("chatrooms.9.v2") is None


def test_to_jsonable_handles_messages():
    m = ChatMessage(chat_payload("hi", username="Bob"), "xqc", 1)
    assert json.dumps(to_jsonable({"m": m}))


# ---------------------------------------------------------------- messages
def test_message_text_emotes_mentions_command():
    m = ChatMessage(chat_payload("hola [emote:37226:KEKW] @Bob_x !ban bob 5m"), "xqc", 1)
    assert m.text == "hola KEKW @Bob_x !ban bob 5m"
    assert m.emotes[0].id == "37226" and m.emotes[0].name == "KEKW"
    assert m.mentions == ["bob_x"]
    assert not m.is_emote_only
    c = ChatMessage(chat_payload("!Timeout bob 5m spam"), "xqc", 1).parse_command()
    assert c and c.name == "timeout" and c.args == ["bob", "5m", "spam"] and c.rest == "bob 5m spam"
    assert ChatMessage(chat_payload("hola"), "xqc", 1).parse_command() is None
    assert ChatMessage(chat_payload("[emote:1:A]"), "xqc", 1).is_emote_only


def test_message_badges_and_reply():
    raw = chat_payload(
        "gracias",
        badges=[{"type": "moderator", "text": "Moderator"}, {"type": "subscriber", "text": "Sub", "count": 7}],
        metadata={"original_message": {"id": "o1", "content": "hey"}, "original_sender": {"id": 9, "username": "Ann"}},
    )
    m = ChatMessage(raw, "xqc", 1)
    assert m.is_moderator and m.is_staff and m.is_subscriber and m.subscriber_months == 7 and not m.is_broadcaster
    assert m.is_reply and m.replied_to.original_sender_username == "Ann" and m.replied_to.original_message_id == "o1"


def test_message_without_client_cannot_act():
    import asyncio

    m = ChatMessage(chat_payload("x"), "xqc", 1)
    with pytest.raises(RuntimeError):
        asyncio.run(m.delete())


# ---------------------------------------------------------------- parser
def frame(event, data, channel="chatrooms.1.v2"):
    return PusherFrame(event=event, data=json.dumps(data), channel=channel)


def test_parse_frame_roundtrip_and_garbage():
    f = parse_frame(json.dumps({"event": "x", "channel": "c", "data": "{}"}))
    assert f and f.event == "x" and f.channel == "c"
    assert parse_frame("not json") is None and parse_frame("[1]") is None
    assert short_event_name("App\\Events\\ChatMessageEvent") == "ChatMessageEvent"


def test_parse_ban_timeout_and_permanent():
    p = parse_event(
        frame(
            "App\\Events\\UserBannedEvent",
            {
                "user": {"id": 2, "username": "Bad", "slug": "bad"},
                "banned_by": {"id": 3, "username": "Mod"},
                "permanent": False,
                "expires_at": "2026-01-01T00:10:00+00:00",
            },
        ),
        "xqc",
        1,
    )
    assert (
        p.kind == "ban" and not p.payload.permanent and p.payload.expires_at and p.payload.banned_by.username == "Mod"
    )
    q = parse_event(
        frame("App\\Events\\UserBannedEvent", {"user": {"id": 2, "username": "Bad"}, "permanent": True}), "xqc", 1
    )
    assert q.payload.permanent


def test_parse_kicks_gifted_host_poll_followers_lucky():
    k = parse_event(
        frame(
            "KicksGifted",
            {
                "message": "gg",
                "sender": {"id": 5, "username": "Rich", "username_color": "#f00"},
                "gift": {"gift_id": "g", "name": "Rage Quit", "amount": 500, "tier": "BASIC", "pinned_time": 60},
            },
        ),
        "xqc",
        1,
    )
    assert (
        k.kind == "kicks_gifted"
        and k.payload.amount == 500
        and k.payload.message == "gg"
        and k.payload.sender.username == "Rich"
        and k.payload.pinned_seconds == 60
    )
    h = parse_event(
        frame("StreamHostEvent", {"host_username": "Raider", "number_viewers": 42, "optional_message": "hi"}), "xqc", 1
    )
    assert h.kind == "host" and h.payload.viewers == 42
    po = parse_event(
        frame(
            "PollUpdateEvent",
            {
                "poll": {
                    "title": "Q?",
                    "options": [{"id": 1, "label": "A", "votes": 3}],
                    "duration": 30,
                    "remaining": 12,
                }
            },
        ),
        "xqc",
        1,
    )
    assert po.kind == "poll_updated" and po.payload.options[0].votes == 3 and po.payload.remaining == 12
    f = parse_event(
        frame("FollowersUpdated", {"followersCount": 1000, "username": "new", "followed": True}, "channel.9"), "xqc", 1
    )
    assert f.kind == "followers_updated" and f.payload.followers_count == 1000
    lu = parse_event(
        frame("LuckyUsersWhoGotGiftSubscriptionsEvent", {"usernames": ["a", "b"], "gifter_username": "g"}), "xqc", 1
    )
    assert lu.payload.recipients == ("a", "b")


def test_parse_unknown_and_bad_payload():
    assert parse_event(frame("Whatever", {}), "xqc", 1) is UNKNOWN
    assert parse_event(PusherFrame(event="App\\Events\\ChatMessageEvent", data="not json"), "xqc", 1) is UNKNOWN
    assert parse_event(frame("App\\Events\\MessageDeletedEvent", {}), "xqc", 1) is UNKNOWN


def test_parse_message_deleted_and_chatroom_state_merge():
    d = parse_event(
        frame(
            "App\\Events\\MessageDeletedEvent", {"message": {"id": "abc"}, "aiModerated": True, "violatedRules": ["x"]}
        ),
        "xqc",
        1,
    )
    assert d.payload.message_id == "abc" and d.payload.ai_moderated is True and d.payload.violated_rules == ("x",)
    s1 = merge_chat_state(None, {"slow_mode": {"enabled": True, "message_interval": 30}})
    s2 = merge_chat_state(s1, {"emotes_mode": {"enabled": True}})
    assert s2.slow_mode.enabled and s2.slow_mode.value == 30 and s2.emotes_only.enabled  # partial update keeps the rest
    s3 = merge_chat_state(s2, {"slow_mode": {"enabled": False}})
    assert not s3.slow_mode.enabled and s3.slow_mode.value is None


# ---------------------------------------------------------------- emitter
async def test_emitter_decorator_once_wait_for_and_errors():
    em = EventEmitter()
    seen, errors = [], []

    @em.on("x")
    def sync_listener(v):
        seen.append(("sync", v))

    @em.on("x")
    async def async_listener(v):
        seen.append(("async", v))

    em.once("x", lambda v: seen.append(("once", v)))
    em.on("error", errors.append)
    em.on("x", lambda v: 1 / 0)

    em.emit("x", 1)
    em.emit("x", 2)
    import asyncio

    await asyncio.sleep(0.01)
    assert ("sync", 1) in seen and ("async", 2) in seen and seen.count(("once", 1)) == 1 and ("once", 2) not in seen
    assert len(errors) == 2 and isinstance(errors[0], ZeroDivisionError)

    async def later():
        await asyncio.sleep(0.01)
        em.emit("y", 5, 6)

    asyncio.ensure_future(later())
    assert await em.wait_for("y", timeout=1) == (5, 6)
    with pytest.raises(asyncio.TimeoutError):
        await em.wait_for("never", timeout=0.05)
