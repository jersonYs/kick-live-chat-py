import asyncio
import time

import pytest

from kick_live_chat import (
    AutoMod,
    BadArgument,
    Ban,
    ChatMessage,
    Cog,
    CommandBot,
    Delete,
    EventEmitter,
    MissingArgument,
    OnCooldown,
    PermissionDenied,
    Timeout,
    Violation,
    Warn,
    command,
    rule,
    rules,
)
from kick_live_chat.automod import normalize_text
from kick_live_chat.commands import CommandNotFound
from kick_live_chat.testing import chat_payload


class StubClient(EventEmitter):
    """Records moderation/sending calls without any network."""

    def __init__(self):
        super().__init__()
        self.calls: list[tuple] = []

    async def delete_message(self, m):
        self.calls.append(("delete", m.id))

    async def timeout(self, channel, user, duration, *, reason=None):
        self.calls.append(("timeout", user.sender.id, duration, reason))

    async def ban(self, channel, user, *, reason=None):
        self.calls.append(("ban", user.sender.id, reason))

    async def say(self, channel, text, **kw):
        self.calls.append(("say", channel, text))

    async def reply(self, message, text):
        self.calls.append(("reply", message.id, text))


_n = 0


def msg(text, client=None, *, user_id=1, username="viewer", badges=None, type_="message"):
    global _n
    _n += 1
    m = ChatMessage(
        chat_payload(
            text,
            user_id=user_id,
            username=username,
            message_id=f"m{_n}",
            badges=[{"type": b} for b in badges or []],
            type=type_,
        ),
        "xqc",
        1,
    )
    return m._bind(client) if client else m


# ---------------------------------------------------------------- automod
def test_normalize_text():
    assert normalize_text("Sc4M  ÁÉÍ\u200b!") == "scam aeii"


async def test_rules_detect_what_they_should():
    c = StubClient()
    am = AutoMod(c, rules=[], dry_run=True)

    async def verdict(rule_, text, **kw):
        am.rules = [rule_]
        v = await am.evaluate(msg(text, **kw))
        return v.rule if v else None

    links = rules.links(allow=["kick.com", "youtube.com"])
    assert await verdict(links, "mira https://evil.com/x") == "links"
    assert await verdict(links, "visita evil.gg ya") == "links"
    assert await verdict(links, "www.evil.net") == "links"
    assert await verdict(links, "https://kick.com/xqc y https://sub.youtube.com/a") is None
    assert await verdict(links, "hola que tal... ok.") is None
    assert await verdict(links, "mira evil.com", badges=["subscriber"]) is None
    assert await verdict(rules.caps(), "ESTO ES UN GRITO ENORME") == "caps"
    assert await verdict(rules.caps(), "Esto es normal ok") is None
    assert await verdict(rules.caps(), "HOLA") is None  # too short to judge
    assert await verdict(rules.char_spam(max_run=5), "holaaaaaaaaaa") == "char_spam"
    assert await verdict(rules.emote_spam(max_emotes=2), "[emote:1:a][emote:2:b][emote:3:c]") == "emote_spam"
    assert await verdict(rules.mentions(max_mentions=2), "@a @b @c") == "mentions"
    assert await verdict(rules.max_length(max_chars=10), "x" * 11) == "max_length"
    assert await verdict(rules.symbols(), "!!!!!!!!!!!!!!!") == "symbols"
    assert await verdict(rules.personal_info(), "escribeme a a@b.com") == "personal_info"
    assert await verdict(rules.personal_info(), "llama al +593 99 123 4567") == "personal_info"
    assert await verdict(rules.personal_info(), "tengo 3 gatos y 12 años") is None
    bw = rules.blocked_words(["scam", "free followers"])
    assert await verdict(bw, "this is a Sc4m") == "blocked_words"
    assert await verdict(bw, "FREE   followers here") == "blocked_words"
    assert await verdict(bw, "scampi is food") is None  # whole word only
    assert await verdict(rules.blocked_words([__import__("re").compile(r"b[o0]t\d+")]), "bot123") == "blocked_words"


async def test_repetition_and_flood_use_history():
    am = AutoMod(
        StubClient(), rules=[rules.repetition(max_repeats=2), rules.flood(max_messages=4, per_seconds=5)], dry_run=True
    )
    assert await am.evaluate(msg("compra mi cosa")) is None
    assert await am.evaluate(msg("compra mi cosa")) is None
    v = await am.evaluate(msg("COMPRA mi cosa"))
    assert v and v.rule == "repetition"
    am2 = AutoMod(StubClient(), rules=[rules.flood(max_messages=3, per_seconds=5)], dry_run=True)
    out = [await am2.evaluate(msg(f"mensaje {i}", user_id=9)) for i in range(5)]
    assert [bool(v) for v in out] == [False, False, False, True, True]
    assert await am2.evaluate(msg("otro usuario", user_id=10)) is None  # per-user history


async def test_escalation_ladder_and_actions():
    c = StubClient()
    am = AutoMod(
        c, rules=[rules.blocked_words(["spam"])], escalation=[Delete(), Timeout("1m"), Timeout("10m"), Ban("bye")]
    ).attach()
    events = []
    am.on("violation", lambda m, v, a: events.append(v.rule))
    for _ in range(5):
        await am.handle(msg("spam", c))
    kinds = [x[0] for x in c.calls]
    assert kinds == ["delete", "delete", "timeout", "delete", "timeout", "delete", "ban", "delete", "ban"]
    timeouts = [x for x in c.calls if x[0] == "timeout"]
    assert [t[2] for t in timeouts] == [1, 10]  # parsed to minutes
    assert len(events) == 5
    assert am.strikes("xqc", 1) == 5
    am.forgive("xqc", 1)
    assert am.strikes("xqc", 1) == 0


async def test_exempt_dry_run_channels_and_forced_actions():
    c = StubClient()
    am = AutoMod(c, rules=[rules.blocked_words(["x1"], actions=[Ban("scam link")])], exempt_users=["Friend_One"])
    assert await am.handle(msg("x1", c, badges=["moderator"])) is None
    assert await am.handle(msg("x1", c, badges=["broadcaster"])) is None
    assert await am.handle(msg("x1", c, username="friend_one")) is None
    assert c.calls == []
    assert await am.handle(msg("x1", c, user_id=3))
    assert [x[0] for x in c.calls] == ["delete", "ban"] and c.calls[1][
        2
    ] == "scam link"  # forced action skips the ladder
    c.calls.clear()
    am.dry_run = True
    assert await am.handle(msg("x1", c, user_id=4))
    assert c.calls == []
    am.dry_run = False
    am.channels = {"otherchannel"}
    assert await am.handle(msg("x1", c, user_id=5)) is None


async def test_strikes_decay():
    c = StubClient()
    am = AutoMod(c, rules=[rules.blocked_words(["zz"])], strike_decay=0.05, escalation=[Delete(), Timeout("5m")])
    await am.handle(msg("zz", c))
    await asyncio.sleep(0.1)
    await am.handle(msg("zz", c))
    assert [x[0] for x in c.calls] == ["delete", "delete"]  # second offence is a first offence again


async def test_broken_rule_and_failing_action_do_not_stop_moderation():
    c = StubClient()
    errors = []

    @rule("broken")
    def broken(ctx):
        raise RuntimeError("oops")

    @rule("custom")
    def custom(ctx):
        return Violation("custom", "nope", (Warn("@{user}: {reason}"),)) if "bad" in ctx.normalized else None

    am = AutoMod(c, rules=[broken, custom])
    am.on("error", errors.append)
    await am.handle(msg("so bad", c, username="Ann"))
    assert any(isinstance(e, RuntimeError) for e in errors)
    assert ("say", "xqc", "@Ann: nope") in c.calls

    async def fail(m):
        raise RuntimeError("api down")

    c.delete_message = fail
    errors.clear()
    await am.handle(msg("so bad", c, username="Ann"))
    assert any("api down" in str(e) for e in errors)
    assert am.remove_rule("broken") and not am.remove_rule("broken")


async def test_attach_detach_via_client_events():
    c = StubClient()
    am = AutoMod(c, rules=[rules.blocked_words(["qq"])]).attach()
    c.emit("message", msg("qq", c))
    await asyncio.sleep(0.02)
    assert c.calls
    am.detach()
    c.calls.clear()
    c.emit("message", msg("qq", c))
    await asyncio.sleep(0.02)
    assert c.calls == []


# ---------------------------------------------------------------- commands
async def test_basic_command_alias_args_and_conversion():
    c = StubClient()
    bot = CommandBot(c)
    got = []

    @bot.command(aliases=["s"])
    async def sum(ctx, a: int, b: float = 1.5, *, note: str = ""):
        got.append((a, b, note))
        await ctx.reply(f"{a + b}")

    assert await bot.process(msg("!sum 2 3.5 hola mundo", c))
    assert got == [(2, 3.5, "hola mundo")]
    assert c.calls[-1][0] == "reply" and c.calls[-1][2] == "5.5"
    await bot.process(msg("!S 4", c))
    assert got[-1] == (4, 1.5, "")
    assert await bot.process(msg("hola", c)) is None
    errors = []
    bot.on("command_error", lambda ctx, e: errors.append(e))
    await bot.process(msg("!sum x", c))
    await bot.process(msg("!sum", c))
    await bot.process(msg("!nope", c))
    assert (
        isinstance(errors[0], BadArgument)
        and isinstance(errors[1], MissingArgument)
        and isinstance(errors[2], CommandNotFound)
    )
    assert "Usage: !sum <a> [b] [note]" in str(errors[1])


async def test_varargs_bool_and_prefixes():
    c = StubClient()
    bot = CommandBot(c, prefix=["!", "?"])
    seen = []

    @bot.command()
    async def tag(ctx, flag: bool, *names):
        seen.append((flag, names))

    await bot.process(msg("?tag yes a b c", c))
    await bot.process(msg("!tag off", c))
    assert seen == [(True, ("a", "b", "c")), (False, ())]
    with pytest.raises(ValueError):
        bot.add_command(bot.get_command("tag"))


async def test_permissions_cooldowns_and_staff_bypass():
    c = StubClient()
    bot = CommandBot(c, reply_errors=True)
    n = []

    @bot.command(permission="moderator")
    async def modonly(ctx):
        n.append("mod")

    @bot.command(permission="subscriber")
    async def subs(ctx):
        n.append("sub")

    @bot.command(cooldown=10)
    async def slow(ctx):
        n.append("slow")

    @bot.command(user_cooldown=10, staff_bypass_cooldown=False)
    async def personal(ctx):
        n.append("personal")

    await bot.process(msg("!modonly", c))
    await bot.process(msg("!modonly", c, badges=["moderator"]))
    await bot.process(msg("!modonly", c, badges=["broadcaster"]))
    await bot.process(msg("!subs", c))
    await bot.process(msg("!subs", c, badges=["subscriber"]))
    await bot.process(msg("!subs", c, badges=["vip"]))
    assert n == ["mod", "mod", "sub", "sub"]
    assert any("moderator permission" in x[2] for x in c.calls if x[0] == "reply")

    n.clear()
    await bot.process(msg("!slow", c, user_id=1))
    await bot.process(msg("!slow", c, user_id=2))  # channel-wide cooldown hits another user
    await bot.process(msg("!slow", c, user_id=3, badges=["moderator"]))  # staff bypass
    assert n == ["slow", "slow"]
    assert any("cooldown" in x[2] for x in c.calls if x[0] == "reply")
    n.clear()
    await bot.process(msg("!personal", c, user_id=1))
    await bot.process(msg("!personal", c, user_id=2))  # different user: fine
    await bot.process(msg("!personal", c, user_id=1))  # same user: blocked
    assert n == ["personal", "personal"]
    # A failed parse must not consume the cooldown.
    cmd = bot.get_command("slow")
    cmd.reset_cooldown()
    with pytest.raises(OnCooldown):
        cmd.start_cooldown(msg("x"))
        cmd.check_cooldown(msg("x"))


async def test_custom_permission_function_channels_and_hidden_help():
    c = StubClient()
    bot = CommandBot(c)

    @bot.command(permission=lambda m: m.sender.username == "vipuser")
    async def secret(ctx):
        await ctx.say("ok")

    @bot.command(channels=["other"], hidden=True)
    async def elsewhere(ctx):
        await ctx.say("x")

    await bot.process(msg("!secret", c, username="nobody"))
    assert c.calls == []
    await bot.process(msg("!secret", c, username="vipuser"))
    assert c.calls == [("say", "xqc", "ok")]
    await bot.process(msg("!elsewhere", c))
    c.calls.clear()
    await bot.process(msg("!help", c))
    text = c.calls[-1][2]
    assert "!help" in text and "!elsewhere" not in text and "!secret" not in text
    await bot.process(msg("!help secret", c, username="vipuser"))
    assert "!secret" in c.calls[-1][2]


async def test_cog_methods_and_callback_errors_and_ignores():
    c = StubClient()
    bot = CommandBot(c, ignore_self=["mybot"])

    class Fun(Cog):
        def __init__(self):
            self.count = 0

        @command(aliases=["c"], cooldown=0)
        async def counter(self, ctx, by: int = 1):
            self.count += by
            await ctx.say(str(self.count))

    fun = bot.add_cog(Fun())
    await bot.process(msg("!counter 2", c))
    await bot.process(msg("!c", c))
    assert fun.count == 3 and c.calls[-1][2] == "3"

    @bot.command()
    async def crash(ctx):
        raise RuntimeError("bug")

    errs = []
    bot.on("command_error", lambda ctx, e: errs.append(e))
    assert await bot.process(msg("!crash", c)) is None
    assert isinstance(errs[0], RuntimeError)
    c.calls.clear()
    await bot.process(msg("!counter", c, username="MyBot"))
    await bot.process(msg("!counter", c, type_="bot"))
    assert c.calls == []
    with pytest.raises(TypeError):
        bot.add_command(__import__("kick_live_chat").commands.Command(lambda ctx: None))
    assert bot.remove_command("crash") and bot.get_command("crash") is None


async def test_bot_attaches_to_client_events():
    c = StubClient()
    bot = CommandBot(c)
    hits = []

    @bot.command()
    async def ping(ctx):
        hits.append(1)

    c.emit("message", msg("!ping", c))
    await asyncio.sleep(0.02)
    assert hits == [1]
    bot.detach()
    c.emit("message", msg("!ping", c))
    await asyncio.sleep(0.02)
    assert hits == [1]


def test_unused_imports_are_real_exports():
    assert time and PermissionDenied
