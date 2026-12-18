import asyncio
import json

import httpx
import pytest

from kick_live_chat import AuthError, ChatClient, JoinTarget, Reconnect, ValidationError
from kick_live_chat.constants import chatroom_channel_name
from kick_live_chat.testing import chat_payload, fake_resolver

from .conftest import Recorder

CHANNELS = {"xqc": 1, "pokimane": 2, "a": 11, "b": 12, "c": 13}


def make(server, **kw):
    kw.setdefault("resolver", fake_resolver(CHANNELS, broadcaster_ids={"xqc": 100, "pokimane": 200}))
    kw.setdefault("reconnect", Reconnect(min_delay=0.02, max_delay=0.05))
    return ChatClient(pusher_url=server.url, **kw)


async def test_connect_join_and_receive_message(server):
    client = make(server)
    got = []
    client.on("message", got.append)
    ready = []
    client.on("ready", lambda: ready.append(1))
    joined = []
    client.on("join", joined.append)
    async with client:
        await client.join("XQC")
        await client.wait_for_ready(3)
        await server.wait_subscribed(chatroom_channel_name(1))
        await server.push_message(1, "hola [emote:1:KEKW]", username="Bob", user_id=7)
        await asyncio.sleep(0.1)
    assert ready == [1] and joined == ["xqc"]
    assert len(got) == 1 and got[0].text == "hola KEKW" and got[0].sender.username == "Bob" and got[0].channel == "xqc"
    assert client.get_known_user("xqc", "bob").id == 7


async def test_join_before_connect_subscribes_on_ready(server):
    client = make(server)
    await client.join("xqc")
    await client.connect()
    await client.wait_for_ready(3)
    await server.wait_subscribed(chatroom_channel_name(1))
    await client.close()


async def test_join_with_explicit_ids_skips_resolver(server):
    client = ChatClient(pusher_url=server.url, resolver=fake_resolver({}))
    await client.start([JoinTarget(slug="Zed", chatroom_id=99, broadcaster_user_id=5)])
    await server.wait_subscribed(chatroom_channel_name(99))
    assert client.get_channels() == ["zed"]
    await client.close()


async def test_join_unknown_channel_raises_and_join_all_reports(server):
    client = make(server)
    with pytest.raises(Exception, match="not found"):
        await client.join("nope")
    with pytest.raises(Exception, match="Could not join 1 of 2"):
        await client.join_all(["xqc", "nope"])
    assert client.get_channels() == ["xqc"]


async def test_part_unsubscribes(server):
    client = make(server)
    await client.start(["xqc"])
    await server.wait_subscribed(chatroom_channel_name(1))
    await client.part("xqc")
    await asyncio.sleep(0.1)
    assert chatroom_channel_name(1) in server.unsubscribed and client.get_channels() == []
    await client.close()


async def test_reconnects_and_resubscribes(server):
    client = make(server)
    events = []
    client.on("reconnect", lambda: events.append("reconnect"))
    await client.start(["xqc"])
    await server.wait_subscribed(chatroom_channel_name(1))
    before = server.subscribed.count(chatroom_channel_name(1))
    await server.drop_all()
    for _ in range(100):
        if events:
            break
        await asyncio.sleep(0.02)
    await asyncio.sleep(0.1)
    assert events == ["reconnect"]
    assert server.subscribed.count(chatroom_channel_name(1)) == before + 1
    await client.close()


async def test_close_emits_once_and_stops_reconnecting(server):
    client = make(server)
    closes = []
    client.on("close", lambda *a: closes.append(a))
    await client.start(["xqc"])
    await client.close()
    await client.close()
    await asyncio.sleep(0.1)
    assert len(closes) == 1 and client.status == "closed"
    n = server.connection_count
    await asyncio.sleep(0.2)
    assert server.connection_count == n


async def test_gives_up_after_max_attempts():
    # Nothing listens on this port: every attempt fails.
    client = ChatClient(
        pusher_url="ws://127.0.0.1:1/app/x",
        resolver=fake_resolver({}),
        reconnect=Reconnect(min_delay=0.01, max_delay=0.02, max_attempts=2),
        connect_timeout=1,
    )
    errors, closes = [], []
    client.on("error", errors.append)
    client.on("close", lambda *a: closes.append(a))
    await client.connect()
    with pytest.raises(Exception, match="Gave up"):
        await asyncio.wait_for(client.run_forever(), 5)
    assert closes and errors


async def test_pool_opens_extra_connection_when_full(server):
    client = make(server, channels_per_connection=2)
    await client.start(["a", "b", "c"])
    assert client.connection_count == 2
    await client.wait_for_ready(3)
    for room in (11, 12, 13):
        await server.wait_subscribed(chatroom_channel_name(room))
    assert server.connection_count == 2
    got = []
    client.on("message", got.append)
    await server.push_message(13, "from c")
    await asyncio.sleep(0.1)
    assert got and got[0].channel == "c"
    # Leaving the only channel of the extra connection closes that connection.
    await client.part("c")
    await asyncio.sleep(0.2)
    assert client.connection_count == 1
    await client.close()


async def test_activity_timeout_sends_ping_and_drops_dead_connection(server):
    server.activity_timeout = 1  # seconds
    server.ignore_pings = True
    client = make(server, pong_timeout=0.2, reconnect=Reconnect(min_delay=0.02, max_delay=0.05))
    errors = []
    client.on("error", errors.append)
    await client.start(["xqc"])
    await asyncio.sleep(1.8)
    assert any(f.get("event") == "pusher:ping" for f in server.frames)
    assert server.connection_count >= 2  # dropped and reconnected
    assert any("pong" in str(e).lower() for e in errors)
    await client.destroy()


async def test_messages_async_iterator(server):
    client = make(server)
    await client.start(["xqc", "pokimane"])
    await server.wait_subscribed(chatroom_channel_name(2))
    out = []

    async def consume():
        async for m in client.messages("pokimane"):
            out.append(m.text)

    task = asyncio.ensure_future(consume())
    await asyncio.sleep(0.05)
    await server.push_message(1, "ignored")
    await server.push_message(2, "kept")
    await asyncio.sleep(0.1)
    await client.close()
    await asyncio.wait_for(task, 2)
    assert out == ["kept"]


async def test_chatroom_update_keeps_state_and_ban_event(server):
    client = make(server)
    await client.start(["xqc"])
    await server.wait_subscribed(chatroom_channel_name(1))
    bans, states = [], []
    client.on("ban", bans.append)
    client.on("chatroom_updated", states.append)
    ch = chatroom_channel_name(1)
    await server.push(ch, "App\\Events\\ChatroomUpdatedEvent", {"slow_mode": {"enabled": True, "message_interval": 10}})
    await server.push(ch, "App\\Events\\ChatroomUpdatedEvent", {"emotes_mode": {"enabled": True}})
    await server.push(
        ch, "App\\Events\\UserBannedEvent", {"user": {"id": 9, "username": "Spam", "slug": "spam"}, "permanent": True}
    )
    await asyncio.sleep(0.1)
    st = client.get_chat_state("xqc")
    assert st.slow_mode.value == 10 and st.emotes_only.enabled and len(states) == 2
    assert bans and bans[0].user.username == "Spam"
    await client.close()


async def test_listener_exception_goes_to_error_event(server):
    client = make(server)
    errors = []
    client.on("error", errors.append)

    def boom(_m):
        raise RuntimeError("bug in my bot")

    client.on("message", boom)
    await client.start(["xqc"])
    await server.wait_subscribed(chatroom_channel_name(1))
    await server.push_message(1, "x")
    await server.push_message(1, "y")  # connection survives
    await asyncio.sleep(0.1)
    assert len(errors) == 2 and client.status == "open"
    await client.close()


# ------------------------------------------------------------------ sending & moderation (HTTP mocked)


def api_client(server, rec: Recorder, **kw):
    return make(server, access_token="tok", http_client=rec.client(), send_interval=0, **kw)


async def test_say_requires_token(server):
    with pytest.raises(AuthError):
        await make(server).say("xqc", "hi")


async def test_say_sends_with_broadcaster_id_and_splits_long(server):
    rec = Recorder(
        lambda r: httpx.Response(200, json={"data": {"is_sent": True, "message_id": f"id{len(rec.requests)}"}})
    )
    client = api_client(server, rec)
    await client.join("xqc")
    r = await client.say("xqc", "hola")
    assert r.is_sent and r.message_id == "id1"
    assert rec.body() == {"content": "hola", "type": "user", "broadcaster_user_id": 100}
    assert rec.requests[0].headers["authorization"] == "Bearer tok"
    r = await client.say("xqc", " ".join(["palabra"] * 200), reply_to="m9")
    assert len(r.message_ids) > 1
    bodies = [json.loads(q.content) for q in rec.requests[1:]]
    assert bodies[0]["reply_to_message_id"] == "m9" and all("reply_to_message_id" not in b for b in bodies[1:])
    with pytest.raises(ValidationError):
        await client.say("xqc", "   ")


async def test_say_looks_up_broadcaster_when_unknown(server):
    def handler(req):
        if req.url.path.endswith("/channels"):
            return httpx.Response(200, json={"data": [{"broadcaster_user_id": 300, "slug": "a"}]})
        return httpx.Response(200, json={"data": {"is_sent": True, "message_id": "z"}})

    rec = Recorder(handler)
    client = api_client(server, rec)
    await client.say("a", "hi")
    assert rec.requests[0].url.params["slug"] == "a" and rec.body()["broadcaster_user_id"] == 300
    await client.say("a", "again")
    assert sum(r.url.path.endswith("/channels") for r in rec.requests) == 1  # cached


async def test_timeout_ban_unban_and_message_actions(server):
    rec = Recorder()
    client = api_client(server, rec)
    await client.start(["xqc"])
    await server.wait_subscribed(chatroom_channel_name(1))
    msgs = []
    client.on("message", msgs.append)
    await server.push_message(1, "spam", username="Spammer", user_id=55, message_id="mm1")
    await asyncio.sleep(0.1)
    r = await msgs[0].timeout("10m", "spam")
    assert r.duration_minutes == 10
    assert rec.body() == {"broadcaster_user_id": 100, "user_id": 55, "duration": 10, "reason": "spam"}
    await client.ban("xqc", "spammer", reason="bye")
    assert rec.body() == {"broadcaster_user_id": 100, "user_id": 55, "reason": "bye"}
    await client.unban("xqc", 55)
    assert rec.requests[-1].method == "DELETE" and rec.body() == {"broadcaster_user_id": 100, "user_id": 55}
    await msgs[0].delete()
    assert rec.requests[-1].method == "DELETE" and rec.requests[-1].url.path.endswith("/chat/mm1")
    with pytest.raises(ValidationError, match="broadcaster"):
        await client.ban("xqc", 100)
    with pytest.raises(ValidationError):
        await client.timeout("xqc", 55, "99w")
    await client.close()


async def test_purge_deletes_cached_messages_of_user(server):
    def handler(req):
        if req.url.path.endswith("/chat/gone"):
            return httpx.Response(404, json={"message": "nope"})
        return httpx.Response(200, json={"data": {}})

    rec = Recorder(handler)
    client = api_client(server, rec)
    await client.start(["xqc"])
    await server.wait_subscribed(chatroom_channel_name(1))
    for mid, uid in (("m1", 5), ("gone", 5), ("m3", 6), ("m4", 5)):
        await server.push_message(1, "x", user_id=uid, message_id=mid, username=f"u{uid}")
    await asyncio.sleep(0.15)
    res = await client.purge("xqc", 5)
    assert (res.attempted, res.deleted, res.already_gone, res.failed) == (3, 2, 1, [])
    assert client.get_recent_messages("xqc", 5) == []
    assert len(client.get_recent_messages("xqc")) == 1
    await client.close()


async def test_purge_stops_on_permission_error(server):
    rec = Recorder(lambda r: httpx.Response(403, json={"message": "no"}))
    client = api_client(server, rec)
    await client.start(["xqc"])
    await server.wait_subscribed(chatroom_channel_name(1))
    for i in range(6):
        await server.push_message(1, "x", user_id=5, message_id=f"m{i}")
    await asyncio.sleep(0.15)
    res = await client.purge("xqc", 5, concurrency=1)
    assert res.deleted == 0 and len(res.failed) == 1 and len(rec.requests) == 1
    await client.close()


async def test_message_deleted_event_prunes_cache(server):
    client = make(server)
    await client.start(["xqc"])
    await server.wait_subscribed(chatroom_channel_name(1))
    await server.push_message(1, "x", message_id="keep")
    await server.push_message(1, "x", message_id="drop")
    await server.push(chatroom_channel_name(1), "App\\Events\\MessageDeletedEvent", {"message": {"id": "drop"}})
    await asyncio.sleep(0.15)
    assert [m[0] for m in client.get_recent_messages("xqc")] == ["keep"]
    await client.close()


async def test_active_chatters(server):
    client = make(server)
    await client.start(["xqc"])
    await server.wait_subscribed(chatroom_channel_name(1))
    await server.push_message(1, "x", user_id=1, username="One")
    await server.push_message(1, "x", user_id=2, username="Two")
    await asyncio.sleep(0.1)
    assert {u.username for u in client.get_active_chatters("xqc", 60)} == {"One", "Two"}
    await client.close()


def test_payload_helper_shape():
    assert chat_payload("x")["sender"]["slug"] == "viewer"
