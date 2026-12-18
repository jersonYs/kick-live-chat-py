from __future__ import annotations

import asyncio
import time
from collections import deque
from collections.abc import Awaitable, Callable
from typing import TypeVar

from .errors import QueueFullError

T = TypeVar("T")


class SendQueue:
    """Runs tasks one at a time with a minimum gap (seconds) between their starts.

    A failing task never blocks the ones behind it, and the queue has a hard size limit so a runaway bot
    can't grow memory forever.
    """

    def __init__(self, min_interval: float, max_size: int = 100) -> None:
        self._min_interval = min_interval
        self._max_size = max_size
        self._pending: deque[tuple[Callable[[], Awaitable[object]], asyncio.Future[object]]] = deque()
        self._pump_task: asyncio.Task[None] | None = None
        self._last_start = 0.0

    @property
    def size(self) -> int:
        return len(self._pending)

    async def schedule(self, factory: Callable[[], Awaitable[T]]) -> T:
        if len(self._pending) >= self._max_size:
            raise QueueFullError(f"Send queue is full ({self._max_size} messages waiting). Slow down.")
        fut: asyncio.Future[object] = asyncio.get_running_loop().create_future()
        self._pending.append((factory, fut))
        if self._pump_task is None or self._pump_task.done():
            self._pump_task = asyncio.get_running_loop().create_task(self._pump())
        return await fut  # type: ignore[return-value]

    def clear(self) -> None:
        """Cancels everything still waiting (used on ``destroy()``)."""
        while self._pending:
            _, fut = self._pending.popleft()
            if not fut.done():
                fut.cancel()
        if self._pump_task and not self._pump_task.done():
            self._pump_task.cancel()

    async def _pump(self) -> None:
        while self._pending:
            wait = self._last_start + self._min_interval - time.monotonic()
            if wait > 0:
                await asyncio.sleep(wait)
            if not self._pending:
                break
            factory, fut = self._pending.popleft()
            if fut.cancelled():
                continue
            self._last_start = time.monotonic()
            try:
                result = await factory()
            except asyncio.CancelledError:
                if not fut.done():
                    fut.cancel()
                raise
            except Exception as exc:
                if not fut.done():
                    fut.set_exception(exc)
            else:
                if not fut.done():
                    fut.set_result(result)
