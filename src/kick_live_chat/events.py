"""A small asyncio event emitter: sync and async listeners, decorators, ``wait_for`` and async streams."""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections.abc import AsyncIterator, Callable
from typing import Any

from .errors import to_error

Listener = Callable[..., Any]
_log = logging.getLogger("kick_live_chat")

_END = object()


class EventEmitter:
    """Listeners may be plain functions or coroutine functions.

    * A listener that raises never crashes the emitter: the exception is re-emitted as ``"error"``
      (and ignored if nobody listens, so a bug in one listener can't kill the connection).
    * Coroutine listeners run as tasks; they are tracked so they are not garbage-collected mid-flight.
    * ``on`` works as a plain call *or* as a decorator: ``@client.on("message")``.
    """

    def __init__(self) -> None:
        self._listeners: dict[str, list[tuple[Listener, bool]]] = {}
        self._tasks: set[asyncio.Task[Any]] = set()

    # ------------------------------------------------------------------ registration

    def on(self, event: str, listener: Listener | None = None) -> Any:
        if listener is None:

            def decorator(fn: Listener) -> Listener:
                self._add(event, fn, once=False)
                return fn

            return decorator
        self._add(event, listener, once=False)
        return listener

    def once(self, event: str, listener: Listener | None = None) -> Any:
        if listener is None:

            def decorator(fn: Listener) -> Listener:
                self._add(event, fn, once=True)
                return fn

            return decorator
        self._add(event, listener, once=True)
        return listener

    def _add(self, event: str, listener: Listener, *, once: bool) -> None:
        if not callable(listener):
            raise TypeError("listener must be callable")
        self._listeners.setdefault(event, []).append((listener, once))

    def off(self, event: str, listener: Listener | None = None) -> None:
        items = self._listeners.get(event)
        if not items:
            return
        if listener is None:
            del self._listeners[event]
            return
        self._listeners[event] = [(fn, once) for fn, once in items if not (fn is listener or fn == listener)]
        if not self._listeners[event]:
            del self._listeners[event]

    def remove_all_listeners(self, event: str | None = None) -> None:
        if event is None:
            self._listeners.clear()
        else:
            self._listeners.pop(event, None)

    def listener_count(self, event: str) -> int:
        return len(self._listeners.get(event, ()))

    # ------------------------------------------------------------------ emission

    def emit(self, event: str, *args: Any) -> bool:
        """Calls every listener of ``event``. Never raises. Returns True if anybody listened."""
        items = list(self._listeners.get(event, ()))
        if not items:
            return False
        for fn, once in items:
            if once:
                self._listeners[event] = [(f, o) for f, o in self._listeners.get(event, []) if f is not fn]
                if not self._listeners[event]:
                    self._listeners.pop(event, None)
            try:
                result = fn(*args)
                if inspect.isawaitable(result):
                    self._spawn(result, event)
            except Exception as exc:
                self._listener_failed(event, exc)
        return True

    def _spawn(self, awaitable: Any, event: str) -> None:
        try:
            task = asyncio.ensure_future(awaitable)
        except RuntimeError as exc:  # no running loop
            self._listener_failed(event, exc)
            return
        self._tasks.add(task)
        task.add_done_callback(lambda t, ev=event: self._task_done(t, ev))

    def _task_done(self, task: asyncio.Task[Any], event: str) -> None:
        self._tasks.discard(task)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            self._listener_failed(event, exc)

    def _listener_failed(self, event: str, exc: BaseException) -> None:
        if event == "error":
            _log.debug("error listener raised: %r", exc)
            return
        if self._listeners.get("error"):
            self.emit("error", to_error(exc))
        else:
            _log.debug("listener for %r raised: %r", event, exc)

    # ------------------------------------------------------------------ waiting / streaming

    async def wait_for(
        self,
        event: str,
        check: Callable[..., bool] | None = None,
        timeout: float | None = None,
    ) -> Any:
        """Waits for the next ``event`` (optionally one for which ``check(*args)`` is true).

        Returns the single argument of the event, or the tuple of arguments if it had several.
        Raises ``asyncio.TimeoutError`` after ``timeout`` seconds.
        """
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[Any] = loop.create_future()

        def listener(*args: Any) -> None:
            if fut.done():
                return
            try:
                if check is not None and not check(*args):
                    return
            except Exception as exc:
                fut.set_exception(exc)
                return
            fut.set_result(args[0] if len(args) == 1 else args)

        self.on(event, listener)
        try:
            return await asyncio.wait_for(fut, timeout)
        finally:
            self.off(event, listener)

    async def stream(
        self, *events: str, maxsize: int = 0, until: str | None = "close"
    ) -> AsyncIterator[tuple[str, tuple[Any, ...]]]:
        """Async iterator of ``(event, args)``; ends when the ``until`` event (default ``close``) fires."""
        queue: asyncio.Queue[Any] = asyncio.Queue(maxsize)
        handlers: list[tuple[str, Listener]] = []

        def make(name: str) -> Listener:
            def handler(*args: Any) -> None:
                try:
                    queue.put_nowait((name, args))
                except asyncio.QueueFull:
                    _log.debug("stream queue full, dropping %s", name)

            return handler

        for name in events:
            h = make(name)
            self.on(name, h)
            handlers.append((name, h))
        if until:

            def end(*_a: Any) -> None:
                queue.put_nowait(_END)

            self.on(until, end)
            handlers.append((until, end))
        try:
            while True:
                item = await queue.get()
                if item is _END:
                    return
                yield item
        finally:
            for name, h in handlers:
                self.off(name, h)
