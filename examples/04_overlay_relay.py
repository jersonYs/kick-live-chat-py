"""Relay chat to OBS browser sources: SSE at /events, WebSocket at /ws. Needs `pip install kick-live-chat[server]`."""

import asyncio

import uvicorn

from kick_live_chat import ChatClient, EventHub, create_app
from kick_live_chat.server import attach_client


async def main() -> None:
    client = ChatClient()
    hub = EventHub()
    attach_client(hub, client)
    await client.connect()
    await client.join("mychannel")
    app = create_app(hub=hub, token="change-me")
    await uvicorn.Server(uvicorn.Config(app, port=8000)).serve()


asyncio.run(main())
