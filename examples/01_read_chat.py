"""Print the chat of one or more channels. No token needed to read."""

import asyncio

from kick_live_chat import ChatClient


async def main() -> None:
    async with ChatClient() as client:
        client.on("join", lambda ch: print(f"* joined #{ch}"))
        await client.join_all(["xqc", "kick"])
        async for msg in client.messages():  # or: @client.on("message")
            print(f"#{msg.channel} {msg.sender.username}: {msg.text}")


asyncio.run(main())
