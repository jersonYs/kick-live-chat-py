import asyncio
import base64
import json
import time
from datetime import datetime, timezone

import pytest
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

from kick_live_chat import EventEmitter, EventHub, WebhookError, WebhookReceiver, create_app, verify_signature
from kick_live_chat.server import attach_client

KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
PEM = (
    KEY.public_key().public_bytes(serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo).decode()
)


def sign(mid, ts, body):
    return base64.b64encode(KEY.sign(f"{mid}.{ts}.".encode() + body, padding.PKCS1v15(), hashes.SHA256())).decode()


def now_iso(offset=0.0):
    return datetime.fromtimestamp(time.time() + offset, tz=timezone.utc).isoformat()


def delivery(etype, data, *, mid="m1", ts=None, sign_it=True, sub="s1"):
    body = json.dumps(data).encode()
    ts = ts or now_iso()
    h = {
        "Kick-Event-Message-Id": mid,
        "Kick-Event-Message-Timestamp": ts,
        "Kick-Event-Type": etype,
        "Kick-Event-Version": "1",
        "Kick-Event-Subscription-Id": sub,
    }
    if sign_it:
        h["Kick-Event-Signature"] = sign(mid, ts, body)
    return h, body


USER = {
    "user_id": 7,
    "username": "Ann",
    "channel_slug": "ann",
    "is_verified": False,
    "identity": {"username_color": "#fff", "badges": [{"text": "Moderator", "type": "moderator"}]},
}
BC = {"user_id": 1, "username": "XQC", "channel_slug": "xqc", "identity": None}
CHAT = {"message_id": "k1", "broadcaster": BC, "sender": USER, "content": "hola [emote:1:KEKW]", "emotes": []}


def test_verify_signature():
    body = b'{"a":1}'
    s = sign("id", "t", body)
    assert verify_signature(PEM, "id", "t", body, s)
    assert not verify_signature(PEM, "id", "t", b'{"a":2}', s)
    assert not verify_signature(PEM, "id2", "t", body, s)
    assert not verify_signature(PEM, "id", "t", body, "%%%not-base64")
    assert not verify_signature("garbage", "id", "t", body, s)


async def test_receiver_verifies_dispatches_and_dedupes():
    r = WebhookReceiver(public_key=PEM)
    got, star = [], []
    r.on("chat.message.sent", got.append)
    r.on("*", star.append)
    h, b = delivery("chat.message.sent", CHAT)
    res = await r.handle(h, b)
    assert res.status == 200 and not res.duplicate and res.event.channel == "xqc"
    assert got[0].actor.username == "Ann" and got[0].broadcaster.user_id == 1 and star
    again = await r.handle({k.lower(): v for k, v in h.items()}, b)  # header case does not matter
    assert again.status == 200 and again.duplicate and len(got) == 1


async def test_receiver_rejections():
    r = WebhookReceiver(public_key=PEM, tolerance=300)
    h, b = delivery("chat.message.sent", CHAT)
    assert (await r.handle(h, b + b" ")).status == 401  # body tampered
    assert (await r.handle({k: v for k, v in h.items() if k != "Kick-Event-Signature"}, b)).status == 401
    assert (await r.handle({k: v for k, v in h.items() if k != "Kick-Event-Type"}, b)).status == 400
    h2, b2 = delivery("chat.message.sent", CHAT, mid="old", ts=now_iso(-3600))
    res = await r.handle(h2, b2)
    assert res.status == 401 and "replay" in res.error
    h3, _ = delivery("chat.message.sent", CHAT, mid="nj")
    body = b"not json"
    h3["Kick-Event-Signature"] = sign("nj", h3["Kick-Event-Message-Timestamp"], body)
    assert (await r.handle(h3, body)).status == 400
    h4, _ = delivery("x", CHAT, mid="arr")
    body = b"[1]"
    h4["Kick-Event-Signature"] = sign("arr", h4["Kick-Event-Message-Timestamp"], body)
    assert (await r.handle(h4, body)).status == 400
    with pytest.raises(WebhookError):
        WebhookReceiver()
    loose = WebhookReceiver(verify=False)
    h5, b5 = delivery("channel.followed", {"broadcaster": BC, "follower": USER}, sign_it=False, mid="f")
    res = await loose.handle(h5, b5)
    assert res.status == 200 and res.event.actor.username == "Ann"


async def test_receiver_fetches_and_refreshes_public_key():
    class FakeApi:
        def __init__(self):
            self.calls = 0
            self.pem = "stale"

        async def get_public_key(self):
            self.calls += 1
            return PEM if self.calls > 1 else "-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----"

    api = FakeApi()
    r = WebhookReceiver(api=api)
    h, b = delivery("channel.followed", {"broadcaster": BC, "follower": USER})
    res = await r.handle(h, b)
    assert res.status == 200 and api.calls == 2  # first key was wrong, refetched once


async def test_bridge_to_client_events():
    c = EventEmitter()
    seen = {}
    for n in (
        "message",
        "subscription",
        "gifted_subscriptions",
        "kicks_gifted",
        "ban",
        "live",
        "offline",
        "reward_redeemed",
    ):
        c.on(n, lambda p, n=n: seen.setdefault(n, p))
    c._bind = None
    r = WebhookReceiver(verify=False).bridge(c)

    async def send(etype, data, mid):
        h, b = delivery(etype, data, sign_it=False, mid=mid)
        assert (await r.handle(h, b)).status == 200

    # ChatMessage._bind(client) needs a real-ish client; the EventEmitter stand-in is enough for binding.
    await send("chat.message.sent", {**CHAT, "replies_to": {"message_id": "k0", "content": "orig", "sender": BC}}, "a")
    m = seen["message"]
    assert (
        m.text == "hola KEKW"
        and m.content == "hola [emote:1:KEKW]"
        and m.channel == "xqc"
        and m.sender.username == "Ann"
        and m.is_reply
    )
    assert m.replied_to.original_sender_username == "XQC" and "moderator" in {b.type for b in m.sender.badges}
    await send("channel.subscription.new", {"broadcaster": BC, "subscriber": USER, "duration": 3}, "b")
    assert seen["subscription"].username == "Ann" and seen["subscription"].months == 3
    await send("channel.subscription.gifts", {"broadcaster": BC, "gifter": USER, "giftees": [BC, USER]}, "c")
    assert seen["gifted_subscriptions"].gifter == "Ann" and seen["gifted_subscriptions"].recipients == ("XQC", "Ann")
    await send(
        "kicks.gifted",
        {
            "broadcaster": BC,
            "sender": USER,
            "gift": {"amount": 100, "name": "Rage", "message": "gg", "tier": "BASIC", "type": "BASIC"},
        },
        "d",
    )
    assert seen["kicks_gifted"].amount == 100 and seen["kicks_gifted"].sender.username == "Ann"
    future = now_iso(3600)
    await send(
        "moderation.banned",
        {"broadcaster": BC, "moderator": BC, "banned_user": USER, "metadata": {"reason": "x", "expires_at": future}},
        "e",
    )
    assert not seen["ban"].permanent and seen["ban"].user.username == "Ann"
    await send(
        "livestream.status.updated", {"broadcaster": BC, "is_live": True, "title": "T", "started_at": now_iso()}, "f"
    )
    assert seen["live"].title == "T"
    await send("livestream.status.updated", {"broadcaster": BC, "is_live": False}, "g")
    assert "offline" in seen
    await send(
        "channel.reward.redemption.updated",
        {"broadcaster": BC, "redeemer": USER, "reward": {"title": "Hydrate"}, "user_input": "now"},
        "h",
    )
    assert seen["reward_redeemed"].reward_title == "Hydrate" and seen["reward_redeemed"].username == "Ann"


# ---------------------------------------------------------------- ASGI
class Conn:
    """Minimal ASGI test driver."""

    def __init__(self, app, scope):
        self.app, self.scope = app, scope
        self.inbox: asyncio.Queue = asyncio.Queue()
        self.sent: list = []
        self.got = asyncio.Event()

    async def receive(self):
        return await self.inbox.get()

    async def send(self, msg):
        self.sent.append(msg)
        self.got.set()

    def start(self):
        self.task = asyncio.ensure_future(self.app(self.scope, self.receive, self.send))
        return self

    async def wait_for(self, pred, timeout=2):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if any(pred(m) for m in self.sent):
                return
            self.got.clear()
            try:
                await asyncio.wait_for(self.got.wait(), 0.05)
            except asyncio.TimeoutError:
                pass
        raise AssertionError(f"never saw expected message; got {self.sent}")

    async def close(self, kind="http.disconnect"):
        await self.inbox.put({"type": kind})
        await asyncio.wait_for(self.task, 2)


async def http(app, method, path, body=b"", headers=None, query=b""):
    c = Conn(
        app,
        {
            "type": "http",
            "method": method,
            "path": path,
            "query_string": query,
            "headers": [(k.lower().encode(), v.encode()) for k, v in (headers or {}).items()],
        },
    )
    await c.inbox.put({"type": "http.request", "body": body, "more_body": False})
    await asyncio.wait_for(app(c.scope, c.receive, c.send), 2)
    status = c.sent[0]["status"]
    return status, b"".join(m.get("body", b"") for m in c.sent[1:]), dict(c.sent[0]["headers"])


async def test_app_health_webhook_routes_and_limits():
    rcv = WebhookReceiver(public_key=PEM)
    app = create_app(receiver=rcv, max_body=500)
    st, body, hd = await http(app, "GET", "/health")
    assert st == 200 and json.loads(body)["ok"] and hd[b"access-control-allow-origin"] == b"*"
    h, b = delivery("chat.message.sent", CHAT)
    st, body, _ = await http(app, "POST", "/webhook", b, h)
    assert st == 200 and json.loads(body)["ok"]
    st, body, _ = await http(app, "POST", "/webhook", b, h)
    assert json.loads(body)["duplicate"] is True
    st, _, _ = await http(app, "POST", "/webhook", b, {**h, "Kick-Event-Signature": "AAAA"})
    assert st == 401
    st, _, _ = await http(app, "POST", "/webhook", b"x" * 501, h)
    assert st == 413
    assert (await http(app, "GET", "/nope"))[0] == 404
    assert (await http(app, "OPTIONS", "/events"))[0] == 204
    assert (await http(create_app(), "POST", "/webhook", b"{}"))[0] == 404  # no receiver configured
    assert app.hub.published >= 1


async def test_sse_stream_filters_auth_and_cleanup():
    hub = EventHub()
    app = create_app(hub=hub, token="s3cret", keepalive=0.05)
    assert (await http(app, "GET", "/events"))[0] == 401
    assert (await http(app, "GET", "/events", query=b"token=bad"))[0] == 401
    c = Conn(
        app,
        {
            "type": "http",
            "method": "GET",
            "path": "/events",
            "query_string": b"events=message&channel=XQC",
            "headers": [(b"authorization", b"Bearer s3cret")],
        },
    ).start()
    await c.wait_for(lambda m: m.get("body") == b": connected\n\n")
    assert hub.subscriber_count == 1
    hub.publish("message", {"text": "hi"}, "xqc")
    hub.publish("ban", {"x": 1}, "xqc")  # filtered out by event name
    hub.publish("message", {"text": "other"}, "someoneelse")  # filtered by channel
    await c.wait_for(lambda m: b"event: message" in m.get("body", b""))
    await c.wait_for(lambda m: b": keepalive" in m.get("body", b""))
    bodies = b"".join(m.get("body", b"") for m in c.sent)
    assert b'"text": "hi"' in bodies and b"event: ban" not in bodies and b"someoneelse" not in bodies
    assert c.sent[0]["status"] == 200 and (b"content-type", b"text/event-stream") in c.sent[0]["headers"]
    await c.close()
    assert hub.subscriber_count == 0


async def test_websocket_relay_and_auth():
    hub = EventHub()
    app = create_app(hub=hub, token="t")
    bad = Conn(app, {"type": "websocket", "path": "/ws", "query_string": b"", "headers": []}).start()
    await bad.inbox.put({"type": "websocket.connect"})
    await bad.wait_for(lambda m: m["type"] == "websocket.close" and m["code"] == 4401)
    await asyncio.wait_for(bad.task, 2)
    ok = Conn(
        app, {"type": "websocket", "path": "/ws", "query_string": b"token=t&events=kicks_gifted", "headers": []}
    ).start()
    await ok.inbox.put({"type": "websocket.connect"})
    await ok.wait_for(lambda m: m["type"] == "websocket.accept")
    hub.publish("kicks_gifted", {"amount": 5}, None)
    await ok.wait_for(lambda m: m["type"] == "websocket.send" and json.loads(m["text"])["data"]["amount"] == 5)
    await ok.close("websocket.disconnect")
    assert hub.subscriber_count == 0
    wrong = Conn(app, {"type": "websocket", "path": "/other", "query_string": b"", "headers": []}).start()
    await asyncio.wait_for(wrong.task, 2)
    assert wrong.sent[0]["code"] == 4404


async def test_hub_slow_listener_drops_and_attach_client():
    hub = EventHub(queue_size=2)
    sub = hub.subscribe()
    for i in range(5):
        hub.publish("message", {"i": i}, "xqc")
    assert sub.queue.qsize() == 2  # never blocks the publisher
    c = EventEmitter()
    attach_client(hub, c, ["live"])
    c.emit("live", {"channel": "xqc"})
    assert hub.published == 6


async def test_lifespan():
    app = create_app()
    c = Conn(app, {"type": "lifespan"}).start()
    await c.inbox.put({"type": "lifespan.startup"})
    await c.wait_for(lambda m: m["type"] == "lifespan.startup.complete")
    await c.inbox.put({"type": "lifespan.shutdown"})
    await asyncio.wait_for(c.task, 2)
