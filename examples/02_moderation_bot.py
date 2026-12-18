"""AutoMod with an escalation ladder. Needs a token with chat:write and moderation:ban."""

import asyncio
import os

from kick_live_chat import AutoMod, Ban, ChatClient, Delete, Timeout, rules


async def main() -> None:
    client = ChatClient(access_token=os.environ["KICK_ACCESS_TOKEN"])
    automod = AutoMod(
        client,
        rules=[
            rules.links(allow=["kick.com", "youtube.com"]),
            rules.blocked_words(["free followers", "buy viewers"], actions=[Ban("spam")]),
            rules.caps(),
            rules.repetition(max_repeats=2),
            rules.flood(max_messages=6, per_seconds=5),
        ],
        escalation=[Delete(), Timeout("1m"), Timeout("10m"), Ban("repeated violations")],
        strike_decay=3600,
        dry_run=os.environ.get("DRY_RUN") == "1",  # only report, never act
    ).attach()
    automod.on("violation", lambda m, v, actions: print(f"{m.sender.username}: {v.rule} -> {actions}"))
    async with client:
        await client.join(os.environ.get("CHANNEL", "mychannel"))
        await client.run_forever()


asyncio.run(main())
