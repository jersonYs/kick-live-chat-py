"""Official Kick webhooks (needs a public HTTPS URL, e.g. a tunnel). Needs `kick-live-chat[webhooks,server]`."""

import asyncio
import os

import uvicorn

from kick_live_chat import ChatClient, WebhookReceiver, create_app


async def main() -> None:
    client = ChatClient(access_token=os.environ["KICK_ACCESS_TOKEN"])
    receiver = WebhookReceiver(api=client.api)  # downloads Kick's public key, verifies every signature

    @receiver.on("channel.followed")
    async def followed(ev):
        print(ev.actor.username, "followed", ev.channel)

    receiver.bridge(client)  # AutoMod / CommandBot / ChatLogger now also work from webhooks
    app = create_app(receiver=receiver)  # POST /webhook
    await uvicorn.Server(uvicorn.Config(app, port=8080)).serve()


asyncio.run(main())
