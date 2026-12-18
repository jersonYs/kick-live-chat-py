"""Chat commands with typed arguments, cooldowns, permissions, cogs and timers."""

import asyncio
import os
import random

from kick_live_chat import ChatClient, Cog, CommandBot, TimerManager, command


class Fun(Cog):
    @command(aliases=["dado"], cooldown=5)
    async def dice(self, ctx, sides: int = 6):
        await ctx.reply(f"🎲 {random.randint(1, max(2, sides))}")


async def main() -> None:
    client = ChatClient(access_token=os.environ["KICK_ACCESS_TOKEN"])
    bot = CommandBot(client, prefix="!")
    bot.add_cog(Fun())

    @bot.command(permission="moderator")
    async def shout(ctx, *, text: str):
        await ctx.say(text.upper())

    timers = TimerManager(client)
    timers.add("follow", "mychannel", ["¡Síguenos!", "Usa !dice"], every=600, min_lines=5)
    async with client:
        await client.join("mychannel")
        timers.start()
        await client.run_forever()


asyncio.run(main())
