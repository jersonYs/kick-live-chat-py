"""The asyncio chat client: one or more Pusher connections (pooled, 100 channels each), typed events,
automatic reconnection, a throttled send queue and moderation helpers."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import httpx
from websockets.asyncio.client import ClientConnection
from websockets.asyncio.client import connect as ws_connect
from websockets.exceptions import ConnectionClosedOK

from .api import ChannelInfo, KickApi, SayResult, TokenInfo, TokenSource, UpdateChannelOptions, UserInfo
from .chat_state import default_chat_state
from .constants import (
    BROWSER_UA,
    DEFAULT_ACTIVITY_TIMEOUT,
    DEFAULT_CONNECT_TIMEOUT,
    DEFAULT_PONG_TIMEOUT,
    MAX_CHANNELS_PER_CONNECTION,
    channel_channel_name,
    chatroom_channel_name,
    normalize_slug,
    parse_channel_id,
    parse_chatroom_id,
)
from .credentials import CredentialsResolver, PusherCredentials, build_pusher_url, default_credentials_resolver
from .errors import AuthError, KickChatError, KickConnectionError, ResolveError, ValidationError, to_error
from .events import EventEmitter
from .message import ChatMessage
from .parser import decode_data, parse_event, parse_frame
from .resolver import ChannelResolver, ResolvedChannel, create_resolver
from .send_queue import SendQueue
from .types import ChatState, KnownUser, ModerationResult, PurgeResult, UserRef, UserTarget
from .util import BoundedDict, fits_in_one_message, parse_duration, split_message

_log = logging.getLogger("kick_live_chat")

#: Every event name :class:`ChatClient` can emit.
EVENTS = (
    "connecting", "connect", "ready", "reconnect", "close", "error", "join", "part", "raw",
    "message", "message_deleted", "ban", "unban", "subscription", "gifted_subscriptions", "lucky_giftees",
    "chatroom_updated", "chat_cleared", "message_pinned", "message_unpinned", "reward_redeemed",
    "live", "offline", "kicks_gifted", "host", "poll_updated", "poll_deleted", "followers_updated",
)  # fmt: skip


@dataclass(slots=True, kw_only=True)
class Reconnect:
    """Exponential backoff with jitter. ``max_attempts=None`` retries forever."""

    min_delay: float = 1.0
    max_delay: float = 30.0
    max_attempts: int | None = None
    enabled: bool = True


@dataclass(slots=True, kw_only=True)
class JoinTarget:
    slug: str
    chatroom_id: int
    broadcaster_user_id: int | None = None
    #: Kick's channel id; enables ``live`` / ``offline`` events.
    channel_id: int | None = None


@dataclass(slots=True)
class _Entry:
    slug: str
    chatroom_id: int
    channel_id: int | None = None
    broadcaster_user_id: int | None = None
    state: ChatState | None = None
    conn: _Connection | None = None


@dataclass(slots=True)
class _Cached:
    id: str
    user_id: int
    at: float


@dataclass(slots=True)
class _Seen:
    user_id: int
    at: float
    message: ChatMessage | None = field(default=None, repr=False)


def _backoff(attempt: int, lo: float, hi: float) -> float:
    from .util import backoff_delay

    return backoff_delay(attempt, lo, hi)


class _Connection:
    """One Pusher WebSocket with its own reconnect loop and up to ``channels_per_connection`` channels."""

    def __init__(self, client: ChatClient, index: int) -> None:
        self.client = client
        self.index = index
        self.slugs: set[str] = set()
        self.ws: ClientConnection | None = None
        self.established = False
        self.ever_opened = False
        self.ever_ready = False
        self.attempt = 0
        self.activity_timeout = DEFAULT_ACTIVITY_TIMEOUT
        self.task: asyncio.Task[None] | None = None
        self.finish_error: Exception | None = None
        self._stop = asyncio.Event()

    @property
    def stopping(self) -> bool:
        return self._stop.is_set()

    def start(self) -> None:
        self.task = asyncio.get_running_loop().create_task(self._run(), name=f"kick-conn-{self.index}")

    async def stop(self, *, hard: bool = False) -> None:
        self._stop.set()
        task = self.task
        ws = self.ws
        if task is None or task.done():
            return
        if hard:
            task.cancel()
        elif ws is not None:
            try:
                await ws.close(1000)
            except Exception:
                task.cancel()
        try:
            await asyncio.wait_for(asyncio.shield(task), 5 if not hard else 2)
        except (asyncio.TimeoutError, asyncio.CancelledError):
            task.cancel()
            try:
                await task
            except (asyncio.CancelledError, Exception):
                pass
        except Exception:
            pass

    async def send(self, frame: dict[str, Any]) -> None:
        ws = self.ws
        if ws is None:
            return
        try:
            await ws.send(json.dumps(frame))
        except Exception as e:
            self.client._report(KickConnectionError(f"Could not send a frame: {e}", cause=e))

    async def _delay_or_stop(self, delay: float) -> bool:
        """Sleeps ``delay`` seconds; returns False if asked to stop meanwhile."""
        try:
            await asyncio.wait_for(self._stop.wait(), delay)
            return False
        except asyncio.TimeoutError:
            return True

    async def _wait_to_retry(self) -> bool:
        c = self.client
        if self.stopping:
            return False
        if not c._reconnect.enabled:
            self.finish_error = c._last_error
            return False
        if c._reconnect.max_attempts is not None and self.attempt >= c._reconnect.max_attempts:
            self.finish_error = KickConnectionError(
                f"Gave up after {self.attempt} reconnect attempts.", cause=c._last_error, code="GAVE_UP"
            )
            return False
        delay = _backoff(self.attempt, c._reconnect.min_delay, c._reconnect.max_delay)
        self.attempt += 1
        c._set_status("reconnecting")
        return await self._delay_or_stop(delay)

    async def _run(self) -> None:
        c = self.client
        try:
            while not self.stopping:
                c._set_status("reconnecting" if self.ever_opened else "connecting")
                c._fire("connecting")
                try:
                    url = await c._resolve_url()
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    c._report(KickConnectionError("Could not get Pusher credentials.", cause=e))
                    if not await self._wait_to_retry():
                        break
                    continue
                try:
                    async with ws_connect(
                        url,
                        origin="https://kick.com",  # type: ignore[arg-type]
                        additional_headers={"User-Agent": BROWSER_UA},
                        open_timeout=c._connect_timeout,
                        ping_interval=None,
                        close_timeout=3,
                        max_size=2**22,
                    ) as ws:
                        self.ws = ws
                        if not self.ever_opened:
                            self.ever_opened = True
                            c._on_first_open()
                        await self._session(ws)
                except asyncio.CancelledError:
                    raise
                except ConnectionClosedOK:
                    pass
                except Exception as e:
                    if not self.stopping:
                        c._report(
                            e if isinstance(e, KickChatError) else KickConnectionError(f"WebSocket error: {e}", cause=e)
                        )
                finally:
                    self.ws = None
                    self.established = False
                    c._update_ready()
                if not await self._wait_to_retry():
                    break
        finally:
            c._connection_finished(self)

    async def _session(self, ws: ClientConnection) -> None:
        c = self.client
        deadline = time.monotonic() + c._connect_timeout
        while True:
            timeout = self.activity_timeout if self.established else max(0.01, deadline - time.monotonic())
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout)
            except asyncio.TimeoutError:
                if not self.established:
                    raise KickConnectionError("Pusher handshake timed out.", code="TIMEOUT") from None
                await self.send({"event": "pusher:ping", "data": {}})
                try:
                    raw = await asyncio.wait_for(ws.recv(), c._pong_timeout)
                except asyncio.TimeoutError:
                    raise KickConnectionError("No pong received: dropping the connection.", code="TIMEOUT") from None
            try:
                await c._on_raw(self, raw if isinstance(raw, str) else raw.decode("utf-8", "replace"))
            except Exception as e:
                c._report(to_error(e))


class ChatClient(EventEmitter):
    """Read, send and moderate Kick chat.

    .. code-block:: python

        client = ChatClient()

        @client.on("message")
        async def on_message(msg):
            print(f"#{msg.channel} {msg.sender.username}: {msg.text}")

        await client.connect()
        await client.join("xqc")
        await client.run_forever()

    Reading needs no token. Sending and moderating need ``access_token`` (a string, a callable or a
    :class:`~kick_live_chat.auth.TokenManager`). All durations are in seconds.
    """

    def __init__(
        self,
        *,
        access_token: TokenSource | None = None,
        resolver: ChannelResolver | None = None,
        credentials: CredentialsResolver | None = None,
        pusher_url: str | None = None,
        reconnect: bool | Reconnect = True,
        pong_timeout: float = DEFAULT_PONG_TIMEOUT,
        connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
        request_timeout: float | None = None,
        max_retries: int | None = None,
        send_interval: float = 0.3,
        max_queued_messages: int = 100,
        split_long_messages: bool = True,
        message_cache_size: int = 500,
        channels_per_connection: int = MAX_CHANNELS_PER_CONNECTION,
        api_base_url: str | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        super().__init__()
        if channels_per_connection < 1:
            raise ValueError("channels_per_connection must be at least 1")
        self._pusher_url = pusher_url
        self._credentials = credentials or default_credentials_resolver
        self._cached_credentials: PusherCredentials | None = None
        self._resolver = resolver or create_resolver(client=http_client)
        self._reconnect = reconnect if isinstance(reconnect, Reconnect) else Reconnect(enabled=bool(reconnect))
        self._pong_timeout = pong_timeout
        self._connect_timeout = connect_timeout
        self._split_long = split_long_messages
        self._cache_size = max(0, message_cache_size)
        self._per_conn = channels_per_connection
        self._send_queue = SendQueue(send_interval, max_queued_messages)
        self.api = KickApi(
            tokens=access_token,
            timeout=request_timeout,
            max_retries=max_retries,
            http_client=http_client,
            **({"base_url": api_base_url} if api_base_url else {}),
        )

        self._channels: dict[str, _Entry] = {}
        self._by_chatroom: dict[int, _Entry] = {}
        self._by_channel_id: dict[int, _Entry] = {}
        self._resolved: dict[str, ResolvedChannel] = {}
        self._resolving: dict[str, asyncio.Task[ResolvedChannel]] = {}
        self._user_ids: BoundedDict[str, int] = BoundedDict(20_000)
        self._known_users: BoundedDict[str, KnownUser] = BoundedDict(20_000)
        self._recent: dict[str, list[_Cached]] = {}

        self._conns: list[_Connection] = []
        self._next_conn_index = 0
        self._started = False
        self._manual_close = False
        self._close_emitted = False
        self._ever_opened = False
        self._ever_ready = False
        self._status = "idle"
        self._last_error: Exception | None = None
        self._ready_event = asyncio.Event()
        self._closed_event = asyncio.Event()

    # ================================================================== lifecycle

    @property
    def status(self) -> str:
        """``idle``, ``connecting``, ``open``, ``reconnecting`` or ``closed``."""
        return self._status

    @property
    def is_ready(self) -> bool:
        """True while every Pusher connection is up and subscriptions can be made."""
        return bool(self._conns) and all(c.established for c in self._conns)

    @property
    def connection_count(self) -> int:
        return len(self._conns)

    async def connect(self) -> None:
        """Opens the connection(s) in the background and returns immediately. Safe to call twice.

        Channels joined before or after are subscribed automatically.
        """
        if self._started and not self._closed_event.is_set():
            return
        self._started = True
        self._manual_close = False
        self._close_emitted = False
        self._ever_opened = False
        self._ever_ready = False
        self._closed_event.clear()
        self._ready_event.clear()
        self._conns = []
        self._next_conn_index = 0
        self._new_connection()
        for entry in self._channels.values():
            entry.conn = None
            self._place(entry)

    async def close(self) -> None:
        """Gracefully closes every connection and stops reconnecting. Emits ``close`` once."""
        await self._shutdown(hard=False)

    async def destroy(self) -> None:
        """Like :meth:`close` but kills the sockets immediately and drops queued outgoing messages."""
        await self._shutdown(hard=True)

    async def __aenter__(self) -> ChatClient:
        await self.connect()
        return self

    async def __aexit__(self, *_exc: object) -> None:
        await self.close()

    async def wait_for_ready(self, timeout: float | None = 30.0) -> None:
        """Returns when the connection is ready (immediately if it already is)."""
        if self.is_ready:
            return
        if self._closed_event.is_set():
            raise KickConnectionError("The client was closed before it became ready.", code="CLOSED")
        ready = asyncio.ensure_future(self._ready_event.wait())
        closed = asyncio.ensure_future(self._closed_event.wait())
        try:
            done, _ = await asyncio.wait({ready, closed}, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for f in (ready, closed):
                f.cancel()
        if not done:
            raise KickConnectionError(f"Not ready after {timeout:g} s.", code="TIMEOUT")
        if closed in done and not self.is_ready:
            raise (
                self._last_error
                if isinstance(self._last_error, KickChatError)
                else KickConnectionError("The client was closed before it became ready.", code="CLOSED")
            )

    async def start(
        self, channels: list[str | JoinTarget] | None = None, *, ready_timeout: float | None = 30.0
    ) -> None:
        """``connect()`` + ``join_all(channels)`` + ``wait_for_ready()``."""
        await self.connect()
        if channels:
            await self.join_all(channels)
        await self.wait_for_ready(ready_timeout)

    async def run_forever(self) -> None:
        """Blocks until the client is closed (``close()``, retries exhausted) or the task is cancelled."""
        await self._closed_event.wait()
        if isinstance(self._last_error, KickChatError) and self._last_error.code == "GAVE_UP":
            raise self._last_error

    def run(self, channels: list[str | JoinTarget] | None = None) -> None:
        """Blocking convenience for scripts: connects, joins ``channels`` and runs until Ctrl+C."""

        async def main() -> None:
            await self.connect()
            if channels:
                await self.join_all(channels)
            try:
                await self.run_forever()
            finally:
                await self.close()

        try:
            asyncio.run(main())
        except KeyboardInterrupt:
            pass

    def get_channels(self) -> list[str]:
        """Slugs of the channels this client is joined to."""
        return list(self._channels)

    # ================================================================== channels

    async def join(self, target: str | JoinTarget) -> None:
        """Joins a channel by slug (resolved through the resolver) or with explicit ids, which skips the
        lookup entirely. Resolves once the channel is registered; the ``join`` event fires when Kick
        confirms the subscription."""
        if isinstance(target, str):
            slug = normalize_slug(target)
            if not slug:
                raise ValidationError("Channel name is empty.")
            info = await self._resolve_channel(slug)
        else:
            slug = normalize_slug(target.slug or "")
            if not slug:
                raise ValidationError("join(JoinTarget(slug=..., chatroom_id=...)) needs a slug.")
            if (
                not isinstance(target.chatroom_id, int)
                or isinstance(target.chatroom_id, bool)
                or target.chatroom_id <= 0
            ):
                raise ValidationError(f"chatroom_id must be a positive integer (got {target.chatroom_id!r}).")
            info = ResolvedChannel(
                slug=slug,
                chatroom_id=target.chatroom_id,
                broadcaster_user_id=target.broadcaster_user_id,
                channel_id=target.channel_id,
            )

        slug = normalize_slug(info.slug)
        existing = self._channels.get(slug)
        if existing and existing.chatroom_id == info.chatroom_id:
            # Already joined: just learn any ids we were missing.
            if existing.broadcaster_user_id is None:
                existing.broadcaster_user_id = info.broadcaster_user_id
            if existing.channel_id is None and info.channel_id is not None:
                existing.channel_id = info.channel_id
                self._by_channel_id[info.channel_id] = existing
                await self._subscribe_channel(existing)
            return
        if existing:
            await self._remove_entry(existing)  # same slug, different chatroom: replace it

        entry = _Entry(
            slug=slug,
            chatroom_id=info.chatroom_id,
            channel_id=info.channel_id,
            broadcaster_user_id=info.broadcaster_user_id,
        )
        self._channels[slug] = entry
        self._by_chatroom[entry.chatroom_id] = entry
        if entry.channel_id is not None:
            self._by_channel_id[entry.channel_id] = entry
        self._place(entry)
        await self._subscribe(entry)

    async def join_all(self, targets: list[str | JoinTarget]) -> None:
        """Joins several channels. If some fail, the rest still join and the failures are reported together."""
        results = await asyncio.gather(*(self.join(t) for t in targets), return_exceptions=True)
        failed = [(t, r) for t, r in zip(targets, results, strict=True) if isinstance(r, BaseException)]
        if failed:
            names = ", ".join(t if isinstance(t, str) else t.slug for t, _ in failed)
            first = to_error(failed[0][1])
            raise ResolveError(
                f"Could not join {len(failed)} of {len(targets)} channels: {names}. First error: {first}", cause=first
            )

    async def part(self, channel: str) -> None:
        entry = self._channels.get(normalize_slug(channel))
        if not entry:
            return
        await self._remove_entry(entry)
        self._fire("part", entry.slug)

    async def part_all(self) -> None:
        for slug in self.get_channels():
            await self.part(slug)

    def get_chat_state(self, channel: str) -> ChatState | None:
        """Current chat settings of a joined channel (slow mode, followers-only...), once Kick has reported them."""
        e = self._channels.get(normalize_slug(channel))
        return e.state if e else None

    def get_known_user(self, channel: str, user: str | int) -> KnownUser | None:
        """Everything the client has seen about a user in a channel. Only people who chatted."""
        slug = normalize_slug(channel)
        uid = user if isinstance(user, int) else self._user_ids.get(normalize_slug(user))
        return None if uid is None else self._known_users.get(f"{slug}:{uid}")

    def get_active_chatters(self, channel: str, within: float = 300.0) -> list[KnownUser]:
        """People who chatted in ``channel`` during the last ``within`` seconds (needs the client to have been listening)."""
        slug = normalize_slug(channel)
        cutoff = datetime.now(timezone.utc).timestamp() - within
        return sorted(
            (
                u
                for key, u in self._known_users.items()
                if key.startswith(f"{slug}:") and u.last_seen.timestamp() >= cutoff
            ),
            key=lambda u: u.last_seen,
            reverse=True,
        )

    def get_recent_messages(self, channel: str, user: UserTarget | None = None) -> list[tuple[str, int, datetime]]:
        """Recent messages kept in the local cache (newest last) as ``(message_id, user_id, time)``."""
        items = self._recent.get(normalize_slug(channel), [])
        if user is not None:
            uid = self._known_user_id(user)
            items = [] if uid is None else [m for m in items if m.user_id == uid]
        return [(m.id, m.user_id, datetime.fromtimestamp(m.at, tz=timezone.utc)) for m in items]

    async def messages(self, *channels: str) -> AsyncIterator[ChatMessage]:
        """``async for msg in client.messages():`` — optionally only from some channels. Ends when the client closes."""
        wanted = {normalize_slug(c) for c in channels}
        async for _name, args in self.stream("message"):
            msg = args[0]
            if not wanted or msg.channel in wanted:
                yield msg

    # ================================================================== sending

    async def say(self, channel: str, text: str, *, reply_to: str | None = None, as_bot: bool = False) -> SayResult:
        """Sends a chat message through Kick's official API (needs ``chat:write``). Messages go through a small
        queue so bursts don't hit rate limits, and texts over 500 characters are split."""
        if not isinstance(text, str):
            raise ValidationError("Message text must be a string.")
        content = text.strip()
        if not content:
            raise ValidationError("Cannot send an empty message.")
        self._require_token("say()")
        if self._split_long:
            chunks = split_message(content)
        elif fits_in_one_message(content):
            chunks = [content]
        else:
            raise ValidationError(
                "Message is too long for Kick (500 characters / 2048 bytes) and split_long_messages is off."
            )
        broadcaster_id = None if as_bot else await self._resolve_broadcaster_id(channel)
        results: list[tuple[bool, str]] = []
        for i, chunk in enumerate(chunks):
            r = await self._send_queue.schedule(
                lambda chunk=chunk, i=i: self.api.say(  # type: ignore[misc]
                    content=chunk,
                    broadcaster_user_id=broadcaster_id,
                    reply_to=reply_to if i == 0 else None,
                    as_bot=as_bot,
                )
            )
            results.append(r)
        return SayResult(
            is_sent=all(r[0] for r in results), message_id=results[0][1], message_ids=tuple(r[1] for r in results)
        )

    async def reply(self, message: ChatMessage, text: str) -> SayResult:
        """Shortcut for ``say(message.channel, text, reply_to=message.id)``."""
        return await self.say(message.channel, text, reply_to=message.id)

    # ================================================================== moderation

    async def ban(self, channel: str, user: UserTarget, *, reason: str | None = None) -> ModerationResult:
        """Permanently bans a user (needs ``moderation:ban``; you must be the broadcaster or a moderator there)."""
        self._require_token("ban()")
        slug, bid, uid = await self._moderation_ids(channel, user)
        await self.api.ban(broadcaster_user_id=bid, user_id=uid, reason=reason)
        return ModerationResult(action="ban", channel=slug, broadcaster_user_id=bid, user_id=uid, reason=reason or None)

    async def timeout(
        self, channel: str, user: UserTarget, duration: int | float | str, *, reason: str | None = None
    ) -> ModerationResult:
        """Times a user out. ``duration`` is minutes or ``"30s"``, ``"10m"``, ``"2h"``, ``"1d"``, ``"1w"`` (1 minute to 1 week)."""
        self._require_token("timeout()")
        minutes = parse_duration(duration)
        slug, bid, uid = await self._moderation_ids(channel, user)
        await self.api.ban(broadcaster_user_id=bid, user_id=uid, duration_minutes=minutes, reason=reason)
        return ModerationResult(
            action="timeout",
            channel=slug,
            broadcaster_user_id=bid,
            user_id=uid,
            duration_minutes=minutes,
            reason=reason or None,
        )

    async def unban(self, channel: str, user: UserTarget) -> ModerationResult:
        """Lifts a ban or a timeout."""
        self._require_token("unban()")
        slug, bid, uid = await self._moderation_ids(channel, user, allow_broadcaster=True)
        await self.api.unban(broadcaster_user_id=bid, user_id=uid)
        return ModerationResult(action="unban", channel=slug, broadcaster_user_id=bid, user_id=uid)

    untimeout = unban

    async def delete_message(self, message: str | ChatMessage) -> ModerationResult:
        """Deletes a message by id or :class:`ChatMessage` (needs ``moderation:chat_message:manage``)."""
        self._require_token("delete_message()")
        mid = message if isinstance(message, str) else getattr(message, "id", "")
        if not mid:
            raise ValidationError("delete_message() needs a message id.")
        await self.api.delete_message(mid)
        self._forget_message(mid)
        channel = "" if isinstance(message, str) else message.channel
        entry = self._channels.get(channel)
        return ModerationResult(
            action="delete",
            channel=channel,
            broadcaster_user_id=(entry.broadcaster_user_id if entry else None) or 0,
            message_id=mid,
        )

    async def purge(
        self, channel: str, user: UserTarget, *, limit: int = 100, max_age: float | None = None, concurrency: int = 3
    ) -> PurgeResult:
        """Deletes the recent messages of a user, as far as this client has seen them (Kick's API has no
        "delete all messages of X"). Combine with :meth:`ban` / :meth:`timeout` to clean up after a spammer."""
        self._require_token("purge()")
        slug = normalize_slug(channel)
        uid = self._known_user_id(user)
        if uid is None:
            raise ValidationError(f"purge() needs a user id or a user this client has seen chatting in #{slug}.")
        cutoff = time.time() - max_age if max_age is not None else 0.0
        targets = [m for m in self._recent.get(slug, []) if m.user_id == uid and m.at >= cutoff][-max(1, limit) :][::-1]
        result = PurgeResult(channel=slug, user_id=uid, attempted=len(targets))
        queue = list(targets)

        async def worker() -> None:
            while queue:
                m = queue.pop(0)
                try:
                    await self.api.delete_message(m.id)
                    result.deleted += 1
                    self._forget_message(m.id)
                except Exception as e:
                    err = to_error(e)
                    if getattr(err, "status", None) == 404:
                        result.already_gone += 1
                        self._forget_message(m.id)
                    else:
                        result.failed.append((m.id, err))
                        # A missing permission fails every call: stop early instead of hammering Kick.
                        if type(err).__name__ in ("KickPermissionError", "AuthError"):
                            queue.clear()

        await asyncio.gather(*(worker() for _ in range(max(1, min(concurrency, len(targets) or 1)))))
        return result

    # ================================================================== official API shortcuts

    async def get_channel_info(self, channel: str) -> ChannelInfo:
        """Live info of a channel (title, category, viewers, subscriber counts). Needs ``channel:read``."""
        return await self.api.get_channel(normalize_slug(channel))

    async def get_self(self) -> UserInfo:
        """The account the token belongs to. Needs ``user:read``. Useful to exempt your own bot from AutoMod."""
        users = await self.api.get_users()
        if not users:
            raise AuthError("Kick did not return the token's user.", code="NO_USER")
        return users[0]

    async def update_channel(self, options: UpdateChannelOptions | None = None, **kwargs: Any) -> None:
        """Changes title / category / tags of the token's own channel. Needs ``channel:write``."""
        await self.api.update_channel(options, **kwargs)

    async def introspect_token(self) -> TokenInfo:
        return await self.api.introspect()

    # ================================================================== internals: lookups

    def _require_token(self, what: str) -> None:
        if not self.api.has_token:
            raise AuthError(
                f"{what} needs an `access_token` (OAuth user token). See the README, section 'Getting a token'.",
                code="NO_TOKEN",
            )

    async def _resolve_channel(self, slug: str) -> ResolvedChannel:
        cached = self._resolved.get(slug)
        if cached:
            return cached
        task = self._resolving.get(slug)
        if task is None:

            async def work() -> ResolvedChannel:
                try:
                    r = await self._resolver(slug)
                except KickChatError:
                    raise
                except Exception as e:
                    raise ResolveError(f'The channel resolver failed for "{slug}": {e}', cause=e) from e
                if not r or not isinstance(r.chatroom_id, int) or isinstance(r.chatroom_id, bool) or r.chatroom_id <= 0:
                    raise ResolveError(f'The channel resolver returned an invalid chatroom_id for "{slug}".')
                self._resolved[slug] = r
                return r

            task = asyncio.get_running_loop().create_task(work())
            self._resolving[slug] = task
            task.add_done_callback(lambda _t: self._resolving.pop(slug, None))
        return await asyncio.shield(task)

    async def _resolve_broadcaster_id(self, channel: str) -> int:
        slug = normalize_slug(channel)
        entry = self._channels.get(slug)
        if entry and entry.broadcaster_user_id is not None:
            return entry.broadcaster_user_id
        bid = await self.api.lookup_broadcaster_user_id(slug)
        if entry:
            entry.broadcaster_user_id = bid
        return bid

    def _known_user_id(self, user: UserTarget) -> int | None:
        if isinstance(user, bool):
            return None
        if isinstance(user, int):
            return user
        if isinstance(user, str):
            return self._user_ids.get(normalize_slug(user))
        sender = getattr(user, "sender", None)
        uid = getattr(sender, "id", None) if sender is not None else getattr(user, "id", None)
        return uid if isinstance(uid, int) and not isinstance(uid, bool) else None

    async def _resolve_user_id(self, user: UserTarget) -> int:
        known = self._known_user_id(user)
        if known is not None:
            if known <= 0:
                raise ValidationError(f"Invalid user id: {known}.")
            return known
        if isinstance(user, str):
            slug = normalize_slug(user)
            if not slug:
                raise ValidationError("User name is empty.")
            uid = await self.api.lookup_broadcaster_user_id(slug)  # user slug == channel slug on Kick
            self._user_ids.set(slug, uid)
            return uid
        raise ValidationError("Could not tell which user you mean: pass an id, a username, or a message.")

    async def _moderation_ids(
        self, channel: str, user: UserTarget, *, allow_broadcaster: bool = False
    ) -> tuple[str, int, int]:
        slug = normalize_slug(channel)
        if not slug:
            raise ValidationError("Channel name is empty.")
        bid, uid = await asyncio.gather(self._resolve_broadcaster_id(slug), self._resolve_user_id(user))
        if not allow_broadcaster and uid == bid:
            raise ValidationError("The broadcaster cannot be banned or timed out.", code="CANNOT_MODERATE_BROADCASTER")
        return slug, bid, uid

    def _remember_message(self, entry: _Entry, m: ChatMessage) -> None:
        s = m.sender
        if s.id > 0:
            if s.slug:
                self._user_ids.set(normalize_slug(s.slug), s.id)
            if s.username:
                self._user_ids.set(normalize_slug(s.username), s.id)
            self._known_users.set(
                f"{entry.slug}:{s.id}",
                KnownUser(
                    id=s.id, username=s.username, slug=s.slug, badges=s.badges, last_seen=datetime.now(timezone.utc)
                ),
            )
        if self._cache_size > 0 and m.id and s.id > 0:
            lst = self._recent.setdefault(entry.slug, [])
            lst.append(_Cached(id=m.id, user_id=s.id, at=m.created_at.timestamp()))
            if len(lst) > self._cache_size:
                del lst[: len(lst) - self._cache_size]

    def _forget_message(self, mid: str) -> None:
        for lst in self._recent.values():
            for i, m in enumerate(lst):
                if m.id == mid:
                    del lst[i]
                    break

    def _remember_user_ref(self, u: UserRef) -> None:
        if u.id <= 0:
            return
        if u.slug:
            self._user_ids.set(normalize_slug(u.slug), u.id)
        if u.username:
            self._user_ids.set(normalize_slug(u.username), u.id)

    # ================================================================== internals: connections

    def _new_connection(self) -> _Connection:
        conn = _Connection(self, self._next_conn_index)
        self._next_conn_index += 1
        self._conns.append(conn)
        conn.start()
        return conn

    def _place(self, entry: _Entry) -> None:
        """Assigns a channel to a connection with room, opening a new one when all are full."""
        if not self._started or self._manual_close or entry.conn is not None:
            return
        conn = next((c for c in self._conns if not c.stopping and len(c.slugs) < self._per_conn), None)
        if conn is None:
            conn = self._new_connection()
        conn.slugs.add(entry.slug)
        entry.conn = conn

    async def _remove_entry(self, entry: _Entry) -> None:
        self._channels.pop(entry.slug, None)
        self._by_chatroom.pop(entry.chatroom_id, None)
        if entry.channel_id is not None:
            self._by_channel_id.pop(entry.channel_id, None)
        self._recent.pop(entry.slug, None)
        conn = entry.conn
        if conn is not None:
            conn.slugs.discard(entry.slug)
            if conn.established:
                await conn.send(
                    {"event": "pusher:unsubscribe", "data": {"channel": chatroom_channel_name(entry.chatroom_id)}}
                )
                if entry.channel_id is not None:
                    await conn.send(
                        {"event": "pusher:unsubscribe", "data": {"channel": channel_channel_name(entry.channel_id)}}
                    )
            if not conn.slugs and conn.index > 0 and conn in self._conns:
                self._conns.remove(conn)  # compact: an extra connection nobody uses is closed
                await conn.stop()
        entry.conn = None

    async def _subscribe(self, entry: _Entry) -> None:
        conn = entry.conn
        if conn is None or not conn.established:
            return  # sent on `pusher:connection_established`
        await conn.send(
            {"event": "pusher:subscribe", "data": {"auth": "", "channel": chatroom_channel_name(entry.chatroom_id)}}
        )
        await self._subscribe_channel(entry)

    async def _subscribe_channel(self, entry: _Entry) -> None:
        conn = entry.conn
        if conn is None or not conn.established or entry.channel_id is None:
            return
        await conn.send(
            {"event": "pusher:subscribe", "data": {"auth": "", "channel": channel_channel_name(entry.channel_id)}}
        )

    async def _resolve_url(self) -> str:
        if self._pusher_url:
            return self._pusher_url
        if self._cached_credentials is None:
            self._cached_credentials = await self._credentials()
        return build_pusher_url(self._cached_credentials)

    def _set_status(self, s: str) -> None:
        if self._status == "closed" and self._close_emitted:
            return
        self._status = s

    def _update_ready(self) -> None:
        if self.is_ready:
            self._ready_event.set()
        else:
            self._ready_event.clear()

    def _on_first_open(self) -> None:
        if not self._ever_opened:
            self._ever_opened = True
            self._fire("connect")

    def _connection_finished(self, conn: _Connection) -> None:
        if conn in self._conns and not self._manual_close and conn.index > 0 and not conn.finish_error:
            pass
        alive = [c for c in self._conns if c is not conn and c.task is not None and not c.task.done()]
        if conn.finish_error is not None:
            self._last_error = conn.finish_error
        if not alive:
            self._finish(conn.finish_error)

    def _finish(self, error: Exception | None = None) -> None:
        """Emits ``close`` exactly once per run."""
        self._status = "closed"
        self._closed_event.set()
        self._ready_event.clear()
        if self._close_emitted:
            return
        self._close_emitted = True
        self._fire("close", *([error] if error else []))

    async def _shutdown(self, *, hard: bool) -> None:
        if self._status == "closed" and self._close_emitted:
            return
        self._manual_close = True
        if hard:
            self._send_queue.clear()
        conns = list(self._conns)
        if not conns:
            self._finish()
            return
        await asyncio.gather(*(c.stop(hard=hard) for c in conns))
        if not self._close_emitted:
            self._finish()

    # ================================================================== internals: frames

    async def _on_raw(self, conn: _Connection, raw: str) -> None:
        frame = parse_frame(raw)
        if frame is None:
            return
        self._fire("raw", frame)
        ev = frame.event

        if ev == "pusher:connection_established":
            d = decode_data(frame.data) or {}
            try:
                seconds = float(d.get("activity_timeout"))  # type: ignore[arg-type]
                if seconds > 0:
                    conn.activity_timeout = seconds
            except (TypeError, ValueError):
                pass
            conn.attempt = 0
            conn.established = True
            self._set_status("open")
            for slug in list(conn.slugs):
                entry = self._channels.get(slug)
                if entry:
                    await self._subscribe(entry)
            self._update_ready()
            if not conn.ever_ready:
                conn.ever_ready = True
            if not self._ever_ready:
                self._ever_ready = True
                self._fire("ready")
            else:
                self._fire("reconnect")
            return
        if ev == "pusher:ping":
            await conn.send({"event": "pusher:pong", "data": {}})
            return
        if ev == "pusher:pong":
            return
        if ev == "pusher:error":
            d = decode_data(frame.data) or {}
            try:
                code = int(d.get("code"))  # type: ignore[arg-type]
            except (TypeError, ValueError):
                code = 0
            # 4001 = app key unknown (Kick rotated it): ask Kick again on the next reconnect.
            if code == 4001:
                self._cached_credentials = None
            # 4100-4199: "reconnect immediately".
            if 4100 <= code < 4200:
                conn.attempt = 0
            self._report(
                KickConnectionError(
                    f"Pusher error {d.get('code', '')}: {d.get('message', 'unknown')}",
                    code=f"PUSHER_{d.get('code', 'ERROR')}",
                )
            )
            return
        if ev == "pusher_internal:subscription_succeeded":
            info = self._info_for(frame.channel)
            if info and parse_chatroom_id(frame.channel) is not None:
                self._fire("join", info.slug)
            return
        if ev in ("pusher:subscription_error", "pusher_internal:subscription_error"):
            info = self._info_for(frame.channel)
            self._report(
                KickChatError(
                    f"Kick refused the subscription to {f'#{info.slug}' if info else frame.channel}.",
                    code="SUBSCRIPTION_ERROR",
                )
            )
            return

        info = self._info_for(frame.channel)
        if info is None:
            return
        parsed = parse_event(frame, info.slug, info.chatroom_id, info.state)
        kind, payload = parsed.kind, parsed.payload
        if kind == "unknown":
            return
        if kind == "message":
            payload._bind(self)
            self._remember_message(info, payload)
        elif kind == "message_deleted":
            self._forget_message(payload.message_id)
        elif kind == "chatroom_updated":
            info.state = payload.state
        elif kind in ("ban", "unban"):
            self._remember_user_ref(payload.user)
        elif kind == "chat_cleared":
            self._recent.pop(info.slug, None)
        self._fire(kind, payload)

    def _info_for(self, channel: str | None) -> _Entry | None:
        room = parse_chatroom_id(channel)
        if room is not None:
            return self._by_chatroom.get(room)
        ch = parse_channel_id(channel)
        return None if ch is None else self._by_channel_id.get(ch)

    def _fire(self, event: str, *args: Any) -> None:
        self.emit(event, *args)

    def _report(self, err: Exception) -> None:
        self._last_error = err
        _log.debug("kick-live-chat error: %r", err)
        if self.listener_count("error") > 0:
            self.emit("error", err)


# keep a reference so the helper stays importable for tests
default_state = default_chat_state
