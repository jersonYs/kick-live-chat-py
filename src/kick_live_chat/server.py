"""A dependency-free ASGI app that (1) receives Kick webhooks and (2) relays events as Server-Sent Events and
WebSocket JSON, e.g. for OBS browser-source overlays and TTS alerts.

.. code-block:: python

    hub = EventHub()
    attach_client(hub, client, ["message", "kicks_gifted", "subscription"])
    app = create_app(hub=hub, token="secret")      # uvicorn my_module:app
    # overlay JS:  new EventSource("http://localhost:8000/events?token=secret&events=kicks_gifted")
"""

from __future__ import annotations

import asyncio
import hmac
import json
import logging
from collections.abc import Awaitable, Callable, Iterable, MutableMapping
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs

from .util import to_jsonable
from .webhooks import WebhookReceiver

if TYPE_CHECKING:
    from .client import ChatClient

_log = logging.getLogger("kick_live_chat.server")

Scope = MutableMapping[str, Any]
Receive = Callable[[], Awaitable[MutableMapping[str, Any]]]
Send = Callable[[MutableMapping[str, Any]], Awaitable[None]]


class _Subscriber:
    def __init__(self, events: set[str] | None, channels: set[str] | None, maxsize: int) -> None:
        self.events = events
        self.channels = channels
        self.queue: asyncio.Queue[str] = asyncio.Queue(maxsize)

    def wants(self, event: str, channel: str | None) -> bool:
        return (self.events is None or event in self.events) and (
            self.channels is None or channel is None or channel in self.channels
        )


class EventHub:
    """Fan-out of events to any number of SSE / WebSocket listeners. Slow listeners drop messages, never block."""

    def __init__(self, *, queue_size: int = 500) -> None:
        self._subs: set[_Subscriber] = set()
        self._queue_size = queue_size
        self.published = 0

    @property
    def subscriber_count(self) -> int:
        return len(self._subs)

    def subscribe(self, events: Iterable[str] | None = None, channels: Iterable[str] | None = None) -> _Subscriber:
        sub = _Subscriber(
            set(events) if events else None, {c.lower() for c in channels} if channels else None, self._queue_size
        )
        self._subs.add(sub)
        return sub

    def unsubscribe(self, sub: _Subscriber) -> None:
        self._subs.discard(sub)

    def publish(self, event: str, payload: Any, channel: str | None = None) -> None:
        if channel is None:
            channel = getattr(payload, "channel", None)
        data = json.dumps({"event": event, "channel": channel, "data": to_jsonable(payload)}, ensure_ascii=False)
        self.published += 1
        for sub in list(self._subs):
            if sub.wants(event, channel):
                try:
                    sub.queue.put_nowait(data)
                except asyncio.QueueFull:
                    _log.debug("dropping event for a slow listener")


def attach_client(
    hub: EventHub,
    client: ChatClient,
    events: Iterable[str] = (
        "message",
        "kicks_gifted",
        "subscription",
        "gifted_subscriptions",
        "host",
        "reward_redeemed",
        "ban",
        "live",
        "offline",
    ),
) -> None:
    """Publishes the given client events to the hub."""
    for name in events:
        client.on(name, lambda payload, n=name: hub.publish(n, payload))


def attach_receiver(hub: EventHub, receiver: WebhookReceiver) -> None:
    """Publishes every webhook event to the hub (event name = Kick's event type)."""
    receiver.on("*", lambda ev: hub.publish(ev.type, ev.to_dict(), ev.channel or None))


def _headers(scope: Scope) -> dict[str, str]:
    return {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope.get("headers", [])}


def create_app(
    *,
    hub: EventHub | None = None,
    receiver: WebhookReceiver | None = None,
    webhook_path: str = "/webhook",
    token: str | None = None,
    cors_origin: str | None = "*",
    keepalive: float = 15.0,
    max_body: int = 1_000_000,
) -> Callable[[Scope, Receive, Send], Awaitable[None]]:
    """Routes: ``POST {webhook_path}``, ``GET /events`` (SSE), ``WS /ws``, ``GET /health``.

    ``token`` (if set) is required for ``/events`` and ``/ws`` as ``?token=`` or ``Authorization: Bearer``.
    ``/events`` and ``/ws`` accept ``?events=a,b`` and ``?channel=x,y`` filters.
    """
    hub = hub or EventHub()
    if receiver is not None:
        attach_receiver(hub, receiver)

    def authorized(scope: Scope) -> bool:
        if not token:
            return True
        q = parse_qs(scope.get("query_string", b"").decode())
        given = (q.get("token") or [""])[0]
        auth = _headers(scope).get("authorization", "")
        if auth.lower().startswith("bearer "):
            given = given or auth[7:]
        return hmac.compare_digest(given.encode(), token.encode())

    def filters(scope: Scope) -> tuple[list[str] | None, list[str] | None]:
        q = parse_qs(scope.get("query_string", b"").decode())
        ev = [e for part in q.get("events", []) for e in part.split(",") if e]
        ch = [c for part in q.get("channel", []) for c in part.split(",") if c]
        return ev or None, ch or None

    async def respond(
        send: Send,
        status: int,
        body: bytes = b"",
        ctype: str = "application/json",
        extra: list[tuple[bytes, bytes]] | None = None,
    ) -> None:
        headers = [(b"content-type", ctype.encode()), (b"content-length", str(len(body)).encode())]
        if cors_origin:
            headers.append((b"access-control-allow-origin", cors_origin.encode()))
        await send({"type": "http.response.start", "status": status, "headers": headers + (extra or [])})
        await send({"type": "http.response.body", "body": body})

    async def read_body(receive: Receive) -> bytes | None:
        chunks, size = [], 0
        while True:
            msg = await receive()
            if msg["type"] == "http.disconnect":
                return None
            size += len(msg.get("body", b""))
            if size > max_body:
                return None
            chunks.append(msg.get("body", b""))
            if not msg.get("more_body"):
                return b"".join(chunks)

    async def sse(scope: Scope, receive: Receive, send: Send) -> None:
        events, channels = filters(scope)
        sub = hub.subscribe(events, channels)
        headers = [
            (b"content-type", b"text/event-stream"),
            (b"cache-control", b"no-cache"),
            (b"x-accel-buffering", b"no"),
        ]
        if cors_origin:
            headers.append((b"access-control-allow-origin", cors_origin.encode()))
        await send({"type": "http.response.start", "status": 200, "headers": headers})
        await send({"type": "http.response.body", "body": b": connected\n\n", "more_body": True})
        disconnected = asyncio.ensure_future(_wait_disconnect(receive))
        try:
            while not disconnected.done():
                getter = asyncio.ensure_future(sub.queue.get())
                done, _ = await asyncio.wait(
                    {getter, disconnected}, timeout=keepalive, return_when=asyncio.FIRST_COMPLETED
                )
                if getter in done:
                    data = getter.result()
                    name = json.loads(data)["event"]
                    await send(
                        {
                            "type": "http.response.body",
                            "body": f"event: {name}\ndata: {data}\n\n".encode(),
                            "more_body": True,
                        }
                    )
                else:
                    getter.cancel()
                    if disconnected.done():
                        break
                    await send({"type": "http.response.body", "body": b": keepalive\n\n", "more_body": True})
        finally:
            disconnected.cancel()
            hub.unsubscribe(sub)
            try:
                await send({"type": "http.response.body", "body": b"", "more_body": False})
            except Exception:
                pass

    async def websocket(scope: Scope, receive: Receive, send: Send) -> None:
        first = await receive()
        if first["type"] != "websocket.connect":
            return
        if not authorized(scope):
            await send({"type": "websocket.close", "code": 4401})
            return
        await send({"type": "websocket.accept"})
        events, channels = filters(scope)
        sub = hub.subscribe(events, channels)
        disconnected = asyncio.ensure_future(_wait_ws_disconnect(receive))
        try:
            while not disconnected.done():
                getter = asyncio.ensure_future(sub.queue.get())
                done, _ = await asyncio.wait({getter, disconnected}, return_when=asyncio.FIRST_COMPLETED)
                if getter in done:
                    await send({"type": "websocket.send", "text": getter.result()})
                else:
                    getter.cancel()
        finally:
            disconnected.cancel()
            hub.unsubscribe(sub)

    async def app(scope: Scope, receive: Receive, send: Send) -> None:
        kind = scope["type"]
        if kind == "lifespan":
            while True:
                msg = await receive()
                if msg["type"] == "lifespan.startup":
                    await send({"type": "lifespan.startup.complete"})
                elif msg["type"] == "lifespan.shutdown":
                    await send({"type": "lifespan.shutdown.complete"})
                    return
        path, method = scope.get("path", "/"), scope.get("method", "GET")
        if kind == "websocket":
            if path == "/ws":
                await websocket(scope, receive, send)
            else:
                await send({"type": "websocket.close", "code": 4404})
            return
        if kind != "http":
            return
        if method == "OPTIONS":
            await respond(
                send,
                204,
                b"",
                "text/plain",
                [
                    (b"access-control-allow-headers", b"authorization, content-type"),
                    (b"access-control-allow-methods", b"GET, POST, OPTIONS"),
                ],
            )
        elif path == "/health":
            await respond(
                send,
                200,
                json.dumps({"ok": True, "listeners": hub.subscriber_count, "published": hub.published}).encode(),
            )
        elif path == "/events" and method == "GET":
            if not authorized(scope):
                await respond(send, 401, b'{"error":"unauthorized"}')
            else:
                await sse(scope, receive, send)
        elif path == webhook_path and method == "POST":
            if receiver is None:
                await respond(send, 404, b'{"error":"webhooks are not enabled"}')
                return
            body = await read_body(receive)
            if body is None:
                await respond(send, 413, b'{"error":"body too large"}')
                return
            result = await receiver.handle(_headers(scope), body)
            await respond(
                send,
                result.status,
                json.dumps({"ok": result.status == 200, "error": result.error, "duplicate": result.duplicate}).encode(),
            )
        else:
            await respond(send, 404, b'{"error":"not found"}')

    app.hub = hub  # type: ignore[attr-defined]
    return app


async def _wait_disconnect(receive: Receive) -> None:
    while True:
        if (await receive())["type"] == "http.disconnect":
            return


async def _wait_ws_disconnect(receive: Receive) -> None:
    while True:
        if (await receive())["type"] == "websocket.disconnect":
            return


def serve(app: Callable[[Scope, Receive, Send], Awaitable[None]], host: str = "127.0.0.1", port: int = 8000) -> None:
    """Runs the app with uvicorn (``pip install "kick-live-chat[server]"``)."""
    try:
        import uvicorn
    except ImportError as exc:  # pragma: no cover
        raise RuntimeError('serve() needs uvicorn: pip install "kick-live-chat[server]"') from exc
    uvicorn.run(app, host=host, port=port, log_level="info")
