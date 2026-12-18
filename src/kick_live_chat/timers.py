"""Recurring chat messages (Nightbot-style timers) that only fire when chat is actually active."""

from __future__ import annotations

import asyncio
import inspect
import logging
import random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from .constants import normalize_slug

if TYPE_CHECKING:
    from .client import ChatClient
    from .message import ChatMessage

_log = logging.getLogger("kick_live_chat.timers")

MessageSource = "str | list[str] | Callable[[], str | None | Awaitable[str | None]]"


@dataclass(slots=True)
class Timer:
    name: str
    channel: str
    #: A text, a list of texts (sent in rotation) or a function returning the text (``None`` skips this round).
    message: str | list[str] | Callable[[], str | Awaitable[str | None] | None]
    #: Seconds between messages.
    every: float
    #: Chat lines that must have been written since the last time this timer fired.
    min_lines: int = 0
    #: Random extra delay (0 to ``jitter`` seconds) so timers don't look robotic.
    jitter: float = 0.0
    #: Only send while the channel is live. Needs the client to know the channel id (so ``live``/``offline`` events arrive).
    only_when_live: bool = False
    #: First fire happens after ``every`` seconds unless this is set (seconds).
    initial_delay: float | None = None
    enabled: bool = True
    lines_since: int = field(default=0, repr=False)
    fired: int = field(default=0, repr=False)
    _task: asyncio.Task[None] | None = field(default=None, repr=False)
    _rotation: int = field(default=0, repr=False)


class TimerManager:
    """Add timers, call :meth:`start` once the client is ready, :meth:`stop` on shutdown."""

    def __init__(self, client: ChatClient, *, count_bots: bool = False) -> None:
        self.client = client
        self.timers: dict[str, Timer] = {}
        self._count_bots = count_bots
        self._live: set[str] = set()
        self._running = False
        client.on("message", self._on_message)
        client.on("live", lambda e: self._live.add(e.channel))
        client.on("offline", lambda e: self._live.discard(e.channel))

    def add(
        self,
        name: str,
        channel: str,
        message: str | list[str] | Callable[[], str | Awaitable[str | None] | None],
        *,
        every: float,
        **options: object,
    ) -> Timer:
        if name in self.timers:
            raise ValueError(f"A timer called {name!r} already exists.")
        if every <= 0:
            raise ValueError("`every` must be positive (seconds).")
        if isinstance(message, list) and not message:
            raise ValueError("message list is empty")
        t = Timer(name=name, channel=normalize_slug(channel), message=message, every=every, **options)  # type: ignore[arg-type]
        self.timers[name] = t
        if self._running:
            self._launch(t)
        return t

    def remove(self, name: str) -> bool:
        t = self.timers.pop(name, None)
        if t is None:
            return False
        if t._task:
            t._task.cancel()
        return True

    def set_enabled(self, name: str, enabled: bool) -> None:
        self.timers[name].enabled = enabled

    def start(self) -> None:
        self._running = True
        for t in self.timers.values():
            if t._task is None or t._task.done():
                self._launch(t)

    async def stop(self) -> None:
        self._running = False
        tasks = [t._task for t in self.timers.values() if t._task]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for t in self.timers.values():
            t._task = None

    def _launch(self, t: Timer) -> None:
        t._task = asyncio.get_running_loop().create_task(self._loop(t), name=f"kick-timer-{t.name}")

    def _on_message(self, m: ChatMessage) -> None:
        if not self._count_bots and m.type == "bot":
            return
        for t in self.timers.values():
            if t.channel == m.channel:
                t.lines_since += 1

    async def fire(self, name: str) -> bool:
        """Sends a timer right now, ignoring its conditions. Returns whether something was sent."""
        return await self._send(self.timers[name])

    async def _text(self, t: Timer) -> str | None:
        src = t.message
        if isinstance(src, str):
            return src
        if isinstance(src, list):
            text = src[t._rotation % len(src)]
            t._rotation += 1
            return text
        res = src()
        return (await res) if inspect.isawaitable(res) else res

    async def _send(self, t: Timer) -> bool:
        text = await self._text(t)
        if not text:
            return False
        await self.client.say(t.channel, text)
        t.lines_since = 0
        t.fired += 1
        return True

    async def _loop(self, t: Timer) -> None:
        first = True
        while True:
            delay = (t.initial_delay if (first and t.initial_delay is not None) else t.every) + random.uniform(
                0, t.jitter
            )
            first = False
            await asyncio.sleep(delay)
            if not t.enabled or t.lines_since < t.min_lines:
                continue
            if t.only_when_live and t.channel not in self._live:
                continue
            try:
                await self._send(t)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                _log.debug("timer %s failed: %r", t.name, e)
                self.client._report(e if isinstance(e, Exception) else Exception(str(e)))
