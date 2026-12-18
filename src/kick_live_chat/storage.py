"""SQLite chat/event logging and live chat statistics."""

from __future__ import annotations

import asyncio
import json
import logging
import sqlite3
import threading
import time
from collections import Counter, deque
from collections.abc import Iterable
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .constants import normalize_slug
from .util import to_jsonable

if TYPE_CHECKING:
    from .client import ChatClient
    from .message import ChatMessage

_log = logging.getLogger("kick_live_chat.storage")

LOGGED_EVENTS = (
    "message_deleted", "ban", "unban", "subscription", "gifted_subscriptions", "lucky_giftees", "kicks_gifted",
    "host", "reward_redeemed", "followers_updated", "live", "offline", "message_pinned", "poll_updated",
)  # fmt: skip

_SCHEMA = """
CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY, channel TEXT NOT NULL, user_id INTEGER, username TEXT, content TEXT, text TEXT,
    created_at REAL NOT NULL, badges TEXT, reply_to TEXT
);
CREATE INDEX IF NOT EXISTS idx_messages_channel_time ON messages(channel, created_at);
CREATE INDEX IF NOT EXISTS idx_messages_user ON messages(channel, user_id);
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT, channel TEXT NOT NULL, type TEXT NOT NULL, username TEXT, amount INTEGER,
    data TEXT, ts REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_events_type ON events(channel, type, ts);
"""


class ChatLogger:
    """Writes messages and events to a SQLite file in batches (never blocking the event loop) and answers
    simple questions about them.

    .. code-block:: python

        log = ChatLogger("chat.db").attach(client)
        await log.start()
        ...
        top = await log.top_chatters("xqc", since=time.time() - 3600)
        await log.close()
    """

    def __init__(
        self,
        path: str | Path = "kick_chat.db",
        *,
        batch_size: int = 100,
        flush_interval: float = 2.0,
        channels: Iterable[str] | None = None,
        events: Iterable[str] = LOGGED_EVENTS,
        log_messages: bool = True,
    ) -> None:
        self.path = str(path)
        self.batch_size = batch_size
        self.flush_interval = flush_interval
        self.channels = {normalize_slug(c) for c in channels} if channels is not None else None
        self.event_names = tuple(events)
        self.log_messages = log_messages
        self._msg_rows: list[tuple[Any, ...]] = []
        self._evt_rows: list[tuple[Any, ...]] = []
        self._lock = threading.Lock()
        self._db: sqlite3.Connection | None = None
        self._task: asyncio.Task[None] | None = None
        self._flush_task: asyncio.Future[None] | None = None
        self._client: ChatClient | None = None
        self._handlers: list[tuple[str, Any]] = []

    # ------------------------------------------------------------------ lifecycle

    def attach(self, client: ChatClient) -> ChatLogger:
        self._client = client
        if self.log_messages:
            self._on(client, "message", self._on_message)
        for name in self.event_names:
            self._on(client, name, lambda e, n=name: self._on_event(n, e))
        return self

    def _on(self, client: ChatClient, name: str, fn: Any) -> None:
        client.on(name, fn)
        self._handlers.append((name, fn))

    async def start(self) -> None:
        if self._db is None:
            self._db = await asyncio.to_thread(self._open)
        if self._task is None:
            self._task = asyncio.get_running_loop().create_task(self._loop())

    async def close(self) -> None:
        if self._client:
            for name, fn in self._handlers:
                self._client.off(name, fn)
            self._handlers.clear()
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        if self._db is not None:
            await self.flush()
            await asyncio.to_thread(self._db.close)
            self._db = None

    async def __aenter__(self) -> ChatLogger:
        await self.start()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    def _open(self) -> sqlite3.Connection:
        Path(self.path).expanduser().parent.mkdir(parents=True, exist_ok=True)
        db = sqlite3.connect(self.path, check_same_thread=False)
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript(_SCHEMA)
        return db

    async def _loop(self) -> None:
        while True:
            await asyncio.sleep(self.flush_interval)
            try:
                await self.flush()
            except Exception as e:
                _log.warning("chat log flush failed: %r", e)

    # ------------------------------------------------------------------ capture

    def _wanted(self, channel: str) -> bool:
        return self.channels is None or channel in self.channels

    def _on_message(self, m: ChatMessage) -> None:
        if not self._wanted(m.channel):
            return
        self._msg_rows.append(
            (
                m.id,
                m.channel,
                m.sender.id,
                m.sender.username,
                m.content,
                m.text,
                m.created_at.timestamp(),
                json.dumps([b.type for b in m.sender.badges]),
                m.replied_to.original_message_id if m.replied_to else None,
            )
        )
        if len(self._msg_rows) >= self.batch_size and self._db is not None:
            self._flush_task = asyncio.ensure_future(self.flush())

    def _on_event(self, name: str, e: Any) -> None:
        channel = getattr(e, "channel", "")
        if not self._wanted(channel):
            return
        user = getattr(e, "sender", None) or getattr(e, "user", None)
        username = (
            getattr(user, "username", None)
            or getattr(e, "username", None)
            or getattr(e, "gifter", None)
            or getattr(e, "host_username", None)
        )
        amount = getattr(e, "amount", None)
        self._evt_rows.append(
            (
                channel,
                name,
                username,
                amount if isinstance(amount, int) else None,
                json.dumps(to_jsonable(e), ensure_ascii=False),
                time.time(),
            )
        )

    # ------------------------------------------------------------------ writing

    async def flush(self) -> None:
        if self._db is None:
            return
        with self._lock:
            msgs, self._msg_rows = self._msg_rows, []
            evts, self._evt_rows = self._evt_rows, []
        if msgs or evts:
            await asyncio.to_thread(self._write, msgs, evts)

    def _write(self, msgs: list[tuple[Any, ...]], evts: list[tuple[Any, ...]]) -> None:
        assert self._db is not None
        with self._lock:
            if msgs:
                self._db.executemany("INSERT OR REPLACE INTO messages VALUES (?,?,?,?,?,?,?,?,?)", msgs)
            if evts:
                self._db.executemany(
                    "INSERT INTO events(channel,type,username,amount,data,ts) VALUES (?,?,?,?,?,?)", evts
                )
            self._db.commit()

    # ------------------------------------------------------------------ queries

    async def _query(self, sql: str, params: tuple[Any, ...] = ()) -> list[sqlite3.Row]:
        if self._db is None:
            raise RuntimeError("ChatLogger is not started: call `await logger.start()` first.")
        await self.flush()

        def run() -> list[sqlite3.Row]:
            assert self._db is not None
            with self._lock:
                self._db.row_factory = sqlite3.Row
                try:
                    return self._db.execute(sql, params).fetchall()
                finally:
                    self._db.row_factory = None

        return await asyncio.to_thread(run)

    async def message_count(self, channel: str, *, since: float = 0.0) -> int:
        rows = await self._query(
            "SELECT COUNT(*) c FROM messages WHERE channel=? AND created_at>=?", (normalize_slug(channel), since)
        )
        return int(rows[0]["c"])

    async def top_chatters(self, channel: str, *, since: float = 0.0, limit: int = 10) -> list[tuple[str, int]]:
        rows = await self._query(
            "SELECT username, COUNT(*) c FROM messages WHERE channel=? AND created_at>=? GROUP BY user_id ORDER BY c DESC LIMIT ?",
            (normalize_slug(channel), since, limit),
        )
        return [(r["username"], r["c"]) for r in rows]

    async def search(self, channel: str, text: str, *, limit: int = 50) -> list[dict[str, Any]]:
        like = "%" + text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_") + "%"
        rows = await self._query(
            "SELECT * FROM messages WHERE channel=? AND text LIKE ? ESCAPE '\\' ORDER BY created_at DESC LIMIT ?",
            (normalize_slug(channel), like, limit),
        )
        return [dict(r) for r in rows]

    async def user_messages(self, channel: str, username: str, *, limit: int = 50) -> list[dict[str, Any]]:
        rows = await self._query(
            "SELECT * FROM messages WHERE channel=? AND lower(username)=lower(?) ORDER BY created_at DESC LIMIT ?",
            (normalize_slug(channel), username, limit),
        )
        return [dict(r) for r in rows]

    async def events(
        self, channel: str, type: str | None = None, *, since: float = 0.0, limit: int = 100
    ) -> list[dict[str, Any]]:
        sql = (
            "SELECT * FROM events WHERE channel=? AND ts>=?"
            + (" AND type=?" if type else "")
            + " ORDER BY ts DESC LIMIT ?"
        )
        params: tuple[Any, ...] = (normalize_slug(channel), since, *((type,) if type else ()), limit)
        out = []
        for r in await self._query(sql, params):
            d = dict(r)
            d["data"] = json.loads(d["data"]) if d.get("data") else None
            out.append(d)
        return out

    async def top_gifters(self, channel: str, *, since: float = 0.0, limit: int = 10) -> list[tuple[str, int]]:
        """Who sent the most Kicks (from ``kicks_gifted`` events this logger recorded)."""
        rows = await self._query(
            "SELECT username, SUM(amount) s FROM events WHERE channel=? AND type='kicks_gifted' AND ts>=? GROUP BY lower(username) ORDER BY s DESC LIMIT ?",
            (normalize_slug(channel), since, limit),
        )
        return [(r["username"], int(r["s"] or 0)) for r in rows]

    async def activity_per_minute(self, channel: str, *, since: float = 0.0) -> list[tuple[int, int]]:
        """``[(minute_epoch, messages)]`` for charts."""
        rows = await self._query(
            "SELECT CAST(created_at/60 AS INTEGER)*60 m, COUNT(*) c FROM messages WHERE channel=? AND created_at>=? GROUP BY m ORDER BY m",
            (normalize_slug(channel), since),
        )
        return [(r["m"], r["c"]) for r in rows]

    async def export_jsonl(self, path: str | Path, channel: str | None = None) -> int:
        """Writes every message (optionally of one channel) as JSON lines. Returns how many."""
        sql, params = (
            ("SELECT * FROM messages WHERE channel=? ORDER BY created_at", (normalize_slug(channel),))
            if channel
            else ("SELECT * FROM messages ORDER BY created_at", ())
        )
        rows = await self._query(sql, params)

        def write() -> None:
            with open(path, "w", encoding="utf-8") as f:
                for r in rows:
                    f.write(json.dumps(dict(r), ensure_ascii=False) + "\n")

        await asyncio.to_thread(write)
        return len(rows)


class ChatStats:
    """Live, in-memory numbers per channel: messages per minute, unique chatters, top emotes and top words."""

    def __init__(self, client: ChatClient, *, window: float = 60.0, max_events: int = 20_000) -> None:
        self.window = window
        self._msgs: dict[str, deque[tuple[float, int, tuple[str, ...], str]]] = {}
        self._max = max_events
        self.totals: Counter[str] = Counter()
        client.on("message", self._on_message)

    def _on_message(self, m: ChatMessage) -> None:
        dq = self._msgs.setdefault(m.channel, deque(maxlen=self._max))
        dq.append((time.monotonic(), m.sender.id, tuple(e.name for e in m.emotes), m.text_without_emotes.lower()))
        self.totals[m.channel] += 1

    def _recent(self, channel: str, window: float | None) -> list[tuple[float, int, tuple[str, ...], str]]:
        cutoff = time.monotonic() - (window or self.window)
        return [e for e in self._msgs.get(normalize_slug(channel), ()) if e[0] >= cutoff]

    def messages_per_minute(self, channel: str, window: float | None = None) -> float:
        w = window or self.window
        return len(self._recent(channel, w)) * 60.0 / w

    def unique_chatters(self, channel: str, window: float | None = None) -> int:
        return len({e[1] for e in self._recent(channel, window)})

    def top_emotes(self, channel: str, n: int = 5, window: float | None = None) -> list[tuple[str, int]]:
        c: Counter[str] = Counter()
        for e in self._recent(channel, window):
            c.update(e[2])
        return c.most_common(n)

    def top_words(
        self, channel: str, n: int = 10, window: float | None = None, *, min_length: int = 3
    ) -> list[tuple[str, int]]:
        c: Counter[str] = Counter()
        for e in self._recent(channel, window):
            c.update(w for w in e[3].split() if len(w) >= min_length and not w.startswith(("!", "@")))
        return c.most_common(n)

    def snapshot(self, channel: str) -> dict[str, Any]:
        return {
            "channel": normalize_slug(channel),
            "window_seconds": self.window,
            "messages_per_minute": round(self.messages_per_minute(channel), 2),
            "unique_chatters": self.unique_chatters(channel),
            "top_emotes": self.top_emotes(channel),
            "total_messages": self.totals[normalize_slug(channel)],
        }
