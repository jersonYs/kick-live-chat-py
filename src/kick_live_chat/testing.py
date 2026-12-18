"""Test helpers for bots built on kick-live-chat: a fake Pusher server and a fake channel resolver.

.. code-block:: python

    async with FakePusherServer() as server:
        client = ChatClient(pusher_url=server.url, resolver=fake_resolver({"xqc": 1}))
        await client.start(["xqc"])
        await server.push_message("xqc", "hello", username="bob")
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from typing import Any

from websockets.asyncio.server import Server, ServerConnection, serve

from .constants import chatroom_channel_name
from .resolver import ChannelResolver, ResolvedChannel


def fake_resolver(channels: dict[str, int], *, broadcaster_ids: dict[str, int] | None = None) -> ChannelResolver:
    """Resolver backed by a dict ``{slug: chatroom_id}``; unknown slugs raise ``ChannelNotFoundError``."""
    from .errors import ChannelNotFoundError

    async def resolve(slug: str) -> ResolvedChannel:
        if slug not in channels:
            raise ChannelNotFoundError(f'Channel "{slug}" not found.')
        return ResolvedChannel(
            slug=slug, chatroom_id=channels[slug], broadcaster_user_id=(broadcaster_ids or {}).get(slug)
        )

    return resolve


def chat_payload(
    content: str,
    *,
    username: str = "viewer",
    user_id: int = 1,
    message_id: str = "m1",
    badges: list[dict[str, Any]] | None = None,
    chatroom_id: int = 1,
    **extra: Any,
) -> dict[str, Any]:
    """A raw ``ChatMessageEvent`` payload shaped like Kick's."""
    return {
        "id": message_id,
        "chatroom_id": chatroom_id,
        "content": content,
        "type": "message",
        "created_at": "2026-01-01T00:00:00Z",
        "sender": {
            "id": user_id,
            "username": username,
            "slug": username.lower().replace("_", "-"),
            "identity": {"color": "#ffffff", "badges": badges or []},
        },
        **extra,
    }


class FakePusherServer:
    """A tiny Pusher-protocol server on ``127.0.0.1``. Records subscriptions and lets tests push events."""

    def __init__(self, *, activity_timeout: int = 120, handshake: bool = True) -> None:
        self.activity_timeout = activity_timeout
        self.handshake = handshake
        self.connections: list[ServerConnection] = []
        self.subscribed: list[str] = []
        self.unsubscribed: list[str] = []
        self.frames: list[dict[str, Any]] = []
        self.connection_count = 0
        self.on_frame: Callable[[ServerConnection, dict[str, Any]], Awaitable[None]] | None = None
        self.ignore_pings = False
        self._server: Server | None = None
        self.port = 0

    @property
    def url(self) -> str:
        return f"ws://127.0.0.1:{self.port}/app/test?protocol=7"

    async def __aenter__(self) -> FakePusherServer:
        await self.start()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.stop()

    async def start(self) -> None:
        self._server = await serve(self._handler, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]

    async def stop(self) -> None:
        for c in list(self.connections):
            try:
                await c.close()
            except Exception:
                pass
        if self._server:
            self._server.close()
            await self._server.wait_closed()

    async def _handler(self, ws: ServerConnection) -> None:
        self.connections.append(ws)
        self.connection_count += 1
        try:
            if self.handshake:
                await ws.send(
                    json.dumps(
                        {
                            "event": "pusher:connection_established",
                            "data": json.dumps({"socket_id": "1.1", "activity_timeout": self.activity_timeout}),
                        }
                    )
                )
            async for raw in ws:
                frame = json.loads(raw)
                self.frames.append(frame)
                ev = frame.get("event")
                data = frame.get("data") or {}
                if ev == "pusher:subscribe":
                    ch = data.get("channel", "")
                    self.subscribed.append(ch)
                    await ws.send(
                        json.dumps({"event": "pusher_internal:subscription_succeeded", "channel": ch, "data": "{}"})
                    )
                elif ev == "pusher:unsubscribe":
                    self.unsubscribed.append(data.get("channel", ""))
                elif ev == "pusher:ping" and not self.ignore_pings:
                    await ws.send(json.dumps({"event": "pusher:pong", "data": "{}"}))
                if self.on_frame:
                    await self.on_frame(ws, frame)
        except Exception:
            pass
        finally:
            if ws in self.connections:
                self.connections.remove(ws)

    async def push(self, channel: str, event: str, data: Any) -> None:
        """Sends ``event`` to every connection subscribed to ``channel``. ``data`` is JSON-encoded like Pusher does."""
        frame = json.dumps(
            {"event": event, "channel": channel, "data": data if isinstance(data, str) else json.dumps(data)}
        )
        for c in list(self.connections):
            await c.send(frame)

    async def push_message(self, chatroom_id: int, content: str, **kw: Any) -> None:
        await self.push(
            chatroom_channel_name(chatroom_id),
            "App\\Events\\ChatMessageEvent",
            chat_payload(content, chatroom_id=chatroom_id, **kw),
        )

    async def drop_all(self) -> None:
        """Abruptly closes every connection (to test reconnection)."""
        for c in list(self.connections):
            await c.close(1011)

    async def wait_subscribed(self, channel: str, timeout: float = 3.0) -> None:
        async def wait() -> None:
            while channel not in self.subscribed:
                await asyncio.sleep(0.01)

        await asyncio.wait_for(wait(), timeout)
