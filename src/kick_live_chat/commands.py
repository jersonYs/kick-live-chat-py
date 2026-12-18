"""A small command framework for chat bots: decorators, aliases, typed arguments, permissions, cooldowns,
groups of commands (cogs) and a built-in help command.

.. code-block:: python

    bot = CommandBot(client, prefix="!")

    @bot.command(aliases=["p"], cooldown=5)
    async def ping(ctx):
        await ctx.reply("pong")

    @bot.command(permission="moderator")
    async def shoutout(ctx, user: str, times: int = 1):
        await ctx.say(f"Go follow {user}! " * times)
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, get_type_hints

from .errors import CommandError, KickChatError
from .events import EventEmitter
from .message import ChatMessage, ParsedCommand

if TYPE_CHECKING:
    from .client import ChatClient

_log = logging.getLogger("kick_live_chat.commands")

#: Role names accepted by ``permission=``. Each level includes the ones above it.
PERMISSION_LEVELS = ("everyone", "subscriber", "vip", "moderator", "broadcaster")


class CommandNotFound(CommandError):
    code = "COMMAND_NOT_FOUND"


class MissingArgument(CommandError):
    code = "MISSING_ARGUMENT"

    def __init__(self, command: Command, param: str) -> None:
        super().__init__(f"Missing argument <{param}>. Usage: {command.usage}")
        self.command, self.param = command, param


class BadArgument(CommandError):
    code = "BAD_ARGUMENT"

    def __init__(self, command: Command, param: str, value: str, expected: str) -> None:
        super().__init__(f'"{value}" is not a valid {expected} for <{param}>. Usage: {command.usage}')
        self.command, self.param = command, param


class OnCooldown(CommandError):
    code = "ON_COOLDOWN"

    def __init__(self, command: Command, retry_after: float) -> None:
        super().__init__(f"!{command.name} is on cooldown ({retry_after:.0f}s left).")
        self.command, self.retry_after = command, retry_after


class PermissionDenied(CommandError):
    code = "PERMISSION_DENIED"

    def __init__(self, command: Command) -> None:
        super().__init__(f"You need {command.permission_label} permission to use !{command.name}.")
        self.command = command


def has_permission(msg: ChatMessage, permission: str | Callable[[ChatMessage], bool]) -> bool:
    if callable(permission):
        return bool(permission(msg))
    if permission == "everyone":
        return True
    if msg.is_broadcaster:
        return True
    if permission == "broadcaster":
        return False
    if msg.is_moderator:
        return True
    if permission == "moderator":
        return False
    if msg.is_vip:
        return True
    if permission == "vip":
        return False
    if permission == "subscriber":
        return msg.is_subscriber or msg.is_founder
    raise ValueError(f"Unknown permission {permission!r}. Use one of {PERMISSION_LEVELS} or a function.")


@dataclass(slots=True)
class Context:
    """Passed to every command callback."""

    bot: CommandBot
    message: ChatMessage
    command: Command
    #: The text after the command name.
    rest: str
    args: list[Any] = field(default_factory=list)
    kwargs: dict[str, Any] = field(default_factory=dict)
    invoked_with: str = ""

    @property
    def client(self) -> ChatClient:
        return self.bot.client

    @property
    def channel(self) -> str:
        return self.message.channel

    @property
    def author(self) -> Any:
        return self.message.sender

    async def say(self, text: str) -> Any:
        return await self.client.say(self.channel, text)

    async def reply(self, text: str) -> Any:
        return await self.message.reply(text)

    async def delete(self) -> Any:
        return await self.message.delete()


Callback = Callable[..., Awaitable[Any]]


@dataclass(slots=True)
class _Cooldown:
    seconds: float
    per_user: bool
    stamps: dict[Any, float] = field(default_factory=dict)


class Command:
    def __init__(
        self,
        callback: Callback,
        *,
        name: str | None = None,
        aliases: Iterable[str] = (),
        description: str = "",
        permission: str | Callable[[ChatMessage], bool] = "everyone",
        cooldown: float = 0.0,
        user_cooldown: float = 0.0,
        channels: Iterable[str] | None = None,
        hidden: bool = False,
        staff_bypass_cooldown: bool = True,
    ) -> None:
        if not asyncio.iscoroutinefunction(callback):
            raise TypeError(f"Command callback {callback!r} must be an `async def` function.")
        has_permission_check = isinstance(permission, str) and permission not in PERMISSION_LEVELS
        if has_permission_check:
            raise ValueError(f"Unknown permission {permission!r}. Use one of {PERMISSION_LEVELS} or a function.")
        self.callback = callback
        self.name = (name or callback.__name__).lower()
        self.aliases = tuple(a.lower() for a in aliases)
        self.description = description or (inspect.getdoc(callback) or "").split("\n")[0]
        self.permission = permission
        self.hidden = hidden
        self.channels = {c.lower().replace("_", "-") for c in channels} if channels is not None else None
        self.staff_bypass_cooldown = staff_bypass_cooldown
        self._cooldowns = [_Cooldown(s, per) for s, per in ((cooldown, False), (user_cooldown, True)) if s > 0]
        self.cog: Any = None
        self._params = self._inspect(callback)

    @property
    def permission_label(self) -> str:
        return self.permission if isinstance(self.permission, str) else "special"

    # ------------------------------------------------------------------ signature

    @staticmethod
    def _inspect(cb: Callback) -> list[inspect.Parameter]:
        params = list(inspect.signature(cb).parameters.values())
        return params

    def _user_params(self) -> list[inspect.Parameter]:
        return self._params[1:]  # skip ctx (a bound cog method has no `self` in its signature)

    @property
    def usage(self) -> str:
        parts = [f"!{self.name}"]
        for p in self._user_params():
            if p.kind is p.VAR_POSITIONAL:
                parts.append(f"[{p.name}...]")
            elif p.default is p.empty and p.kind is not p.KEYWORD_ONLY:
                parts.append(f"<{p.name}>")
            elif p.kind is p.KEYWORD_ONLY and p.default is p.empty:
                parts.append(f"<{p.name}...>")
            else:
                parts.append(f"[{p.name}]")
        return " ".join(parts)

    # ------------------------------------------------------------------ parsing

    def _hints(self) -> dict[str, Any]:
        try:
            return get_type_hints(self.callback)
        except Exception:
            return {}

    def _convert(self, param: inspect.Parameter, raw: str, hints: dict[str, Any]) -> Any:
        t = hints.get(param.name, param.annotation)
        if t in (inspect.Parameter.empty, str, Any):
            return raw
        try:
            if t is bool:
                low = raw.lower()
                if low in ("1", "true", "yes", "y", "on", "si", "sí"):
                    return True
                if low in ("0", "false", "no", "n", "off"):
                    return False
                raise ValueError(raw)
            if t is int:
                return int(raw)
            if t is float:
                return float(raw)
            if callable(t):
                return t(raw)
        except (ValueError, TypeError) as exc:
            name = getattr(t, "__name__", str(t))
            raise BadArgument(self, param.name, raw, name) from exc
        return raw

    def parse_args(self, rest: str) -> tuple[list[Any], dict[str, Any]]:
        hints = self._hints()
        tokens = rest.split()
        args: list[Any] = []
        kwargs: dict[str, Any] = {}
        params = self._user_params()
        i = 0
        for p in params:
            if p.kind is p.VAR_POSITIONAL:
                args.extend(self._convert(p, tok, hints) for tok in tokens[i:])
                i = len(tokens)
            elif p.kind is p.KEYWORD_ONLY:
                # keyword-only parameters swallow the rest of the line: `*, reason: str`
                text = " ".join(tokens[i:])
                if not text:
                    if p.default is p.empty:
                        raise MissingArgument(self, p.name)
                else:
                    kwargs[p.name] = self._convert(p, text, hints)
                i = len(tokens)
            elif i < len(tokens):
                args.append(self._convert(p, tokens[i], hints))
                i += 1
            elif p.default is p.empty:
                raise MissingArgument(self, p.name)
        return args, kwargs

    # ------------------------------------------------------------------ guards

    def check_allowed(self, msg: ChatMessage) -> None:
        if self.channels is not None and msg.channel not in self.channels:
            raise CommandNotFound(f"!{self.name} is not enabled in #{msg.channel}.")
        if not has_permission(msg, self.permission):
            raise PermissionDenied(self)

    def _cooldown_key(self, cd: _Cooldown, msg: ChatMessage) -> Any:
        return (msg.channel, msg.sender.id) if cd.per_user else msg.channel

    def check_cooldown(self, msg: ChatMessage) -> None:
        if self.staff_bypass_cooldown and msg.is_staff:
            return
        now = time.monotonic()
        for cd in self._cooldowns:
            last = cd.stamps.get(self._cooldown_key(cd, msg))
            if last is not None and now - last < cd.seconds:
                raise OnCooldown(self, cd.seconds - (now - last))

    def start_cooldown(self, msg: ChatMessage) -> None:
        if self.staff_bypass_cooldown and msg.is_staff:
            return
        now = time.monotonic()
        for cd in self._cooldowns:
            cd.stamps[self._cooldown_key(cd, msg)] = now

    def reset_cooldown(self) -> None:
        for cd in self._cooldowns:
            cd.stamps.clear()


def command(name: str | None = None, **options: Any) -> Callable[[Callback], Command]:
    """Standalone decorator, mainly for cogs: the resulting :class:`Command` is registered by ``bot.add_cog``."""

    def deco(fn: Callback) -> Command:
        return Command(fn, name=name, **options)

    return deco


class Cog:
    """Group commands in a class. Use ``@command()`` on methods and ``bot.add_cog(MyCog())``."""


class CommandBot(EventEmitter):
    """Dispatches chat messages to commands.

    Events: ``command(ctx)`` before running, ``command_error(ctx_or_message, error)``, ``command_done(ctx)``.
    By default errors in a command are *not* answered in chat (silent bots are less annoying); set
    ``reply_errors=True`` to answer bad usage, cooldowns and missing permissions.
    """

    def __init__(
        self,
        client: ChatClient,
        *,
        prefix: str | Iterable[str] = "!",
        case_sensitive: bool = False,
        reply_errors: bool = False,
        ignore_bots: bool = True,
        ignore_self: Iterable[str | int] = (),
        help_command: bool = True,
        auto_attach: bool = True,
    ) -> None:
        super().__init__()
        self.client = client
        self.prefixes = tuple([prefix] if isinstance(prefix, str) else prefix)
        if not self.prefixes or not all(self.prefixes):
            raise ValueError("prefix cannot be empty")
        self.case_sensitive = case_sensitive
        self.reply_errors = reply_errors
        self.ignore_bots = ignore_bots
        self._ignore_self = {s.lower() if isinstance(s, str) else s for s in ignore_self}
        self.commands: dict[str, Command] = {}
        self._lookup: dict[str, Command] = {}
        self._attached = False
        if help_command:
            self.add_command(
                Command(self._help, name="help", aliases=["commands"], description="List the available commands.")
            )
        if auto_attach:
            self.attach()

    # ------------------------------------------------------------------ registration

    def attach(self) -> CommandBot:
        if not self._attached:
            self.client.on("message", self.process)
            self._attached = True
        return self

    def detach(self) -> None:
        if self._attached:
            self.client.off("message", self.process)
            self._attached = False

    def _key(self, s: str) -> str:
        return s if self.case_sensitive else s.lower()

    def add_command(self, cmd: Command) -> Command:
        for n in (cmd.name, *cmd.aliases):
            k = self._key(n)
            if k in self._lookup:
                raise ValueError(f"Command or alias {n!r} is already registered.")
        self.commands[cmd.name] = cmd
        for n in (cmd.name, *cmd.aliases):
            self._lookup[self._key(n)] = cmd
        return cmd

    def remove_command(self, name: str) -> Command | None:
        cmd = self._lookup.get(self._key(name))
        if cmd is None:
            return None
        self.commands.pop(cmd.name, None)
        for n in (cmd.name, *cmd.aliases):
            self._lookup.pop(self._key(n), None)
        return cmd

    def command(self, name: str | None = None, **options: Any) -> Callable[[Callback], Command]:
        """``@bot.command(aliases=[...], permission="moderator", cooldown=10)``"""

        def deco(fn: Callback) -> Command:
            return self.add_command(Command(fn, name=name, **options))

        return deco

    def add_cog(self, cog: Any) -> Any:
        for attr in dir(cog):
            obj = inspect.getattr_static(cog, attr, None)
            if isinstance(obj, Command):
                bound = Command(
                    obj.callback.__get__(cog), name=obj.name, aliases=obj.aliases, description=obj.description, permission=obj.permission,
                    channels=obj.channels, hidden=obj.hidden, staff_bypass_cooldown=obj.staff_bypass_cooldown,
                )  # fmt: skip
                bound._cooldowns = [_Cooldown(c.seconds, c.per_user) for c in obj._cooldowns]
                bound.cog = cog
                self.add_command(bound)
        return cog

    def get_command(self, name: str) -> Command | None:
        return self._lookup.get(self._key(name))

    # ------------------------------------------------------------------ dispatch

    def _strip_prefix(self, msg: ChatMessage) -> ParsedCommand | None:
        for p in self.prefixes:
            parsed = msg.parse_command(p)
            if parsed:
                return parsed
        return None

    async def process(self, msg: ChatMessage) -> Context | None:
        """Called for every message. Returns the :class:`Context` when a command ran."""
        if self.ignore_bots and msg.type == "bot":
            return None
        if msg.sender.id in self._ignore_self or msg.sender.username.lower() in self._ignore_self:
            return None
        parsed = self._strip_prefix(msg)
        if parsed is None:
            return None
        name = parsed.name if not self.case_sensitive else msg.text.strip()[len(self._prefix_used(msg)) :].split()[0]
        cmd = self._lookup.get(self._key(name))
        if cmd is None:
            self.emit("command_error", msg, CommandNotFound(f"Unknown command: {name}"))
            return None
        ctx = Context(bot=self, message=msg, command=cmd, rest=parsed.rest, invoked_with=name)
        try:
            cmd.check_allowed(msg)
            cmd.check_cooldown(msg)
            ctx.args, ctx.kwargs = cmd.parse_args(parsed.rest)
            cmd.start_cooldown(msg)
            self.emit("command", ctx)
            await cmd.callback(ctx, *ctx.args, **ctx.kwargs)
        except CommandNotFound as e:
            self.emit("command_error", ctx, e)
            return None
        except CommandError as e:
            await self._on_error(ctx, e)
            return None
        except Exception as e:
            await self._on_error(ctx, e)
            return None
        self.emit("command_done", ctx)
        return ctx

    def _prefix_used(self, msg: ChatMessage) -> str:
        t = msg.text.strip()
        return next((p for p in self.prefixes if t.startswith(p)), self.prefixes[0])

    async def _on_error(self, ctx: Context, err: Exception) -> None:
        self.emit("command_error", ctx, err)
        if not isinstance(err, CommandError):
            _log.exception("command !%s failed", ctx.command.name, exc_info=err)
            if self.listener_count("command_error") == 0:
                self.client.emit("error", err)
            return
        if self.reply_errors:
            try:
                await ctx.reply(str(err))
            except KickChatError:
                pass

    # ------------------------------------------------------------------ built-in

    async def _help(self, ctx: Context, name: str = "") -> None:
        """List the available commands."""
        p = self.prefixes[0]
        if name:
            cmd = self.get_command(name.lstrip(p))
            if cmd is None or cmd.hidden:
                await ctx.reply(f"Unknown command: {name}")
                return
            extra = f" - {cmd.description}" if cmd.description else ""
            await ctx.reply(f"{cmd.usage.replace('!', p, 1)}{extra}")
            return
        usable = sorted(
            c.name for c in self.commands.values() if not c.hidden and has_permission(ctx.message, c.permission)
        )
        await ctx.reply("Commands: " + ", ".join(p + n for n in usable))
