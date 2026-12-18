"""``kick-chat`` command line: watch chat, send, moderate, log, log in, serve an overlay relay."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from . import __version__
from .auth import BOT_SCOPES, MODERATOR_SCOPES, FileTokenStore, TokenManager, login_interactive
from .client import ChatClient
from .errors import KickChatError
from .util import to_jsonable

DEFAULT_TOKEN_FILE = Path(os.environ.get("KICK_TOKEN_FILE", "~/.config/kick-live-chat/tokens.json")).expanduser()

_COLORS = ["31", "32", "33", "34", "35", "36", "91", "92", "93", "94", "95", "96"]


def _color(text: str, code: str, enabled: bool) -> str:
    return f"\x1b[{code}m{text}\x1b[0m" if enabled else text


def format_message(m: Any, *, color: bool = True, show_channel: bool = True) -> str:
    """``[12:03:41] #xqc ★ bob: hola KEKW`` (★ mod, ♛ broadcaster, ✦ sub)."""
    role = "♛ " if m.is_broadcaster else "★ " if m.is_moderator else "✦ " if m.is_subscriber else ""
    name = _color(m.sender.username, _COLORS[hash(m.sender.username.lower()) % len(_COLORS)], color)
    chan = _color(f"#{m.channel} ", "90", color) if show_channel else ""
    stamp = _color(f"[{m.created_at.astimezone().strftime('%H:%M:%S')}]", "90", color)
    return f"{stamp} {chan}{role}{name}: {m.text}"


def _build_client(args: argparse.Namespace, *, need_token: bool = False) -> ChatClient:
    token: Any = args.token or os.environ.get("KICK_ACCESS_TOKEN")
    if token is None:
        store = FileTokenStore(args.token_file)
        if store.load() is not None:
            token = TokenManager(
                store=store,
                client_id=os.environ.get("KICK_CLIENT_ID"),
                client_secret=os.environ.get("KICK_CLIENT_SECRET"),
            )
    if need_token and token is None:
        raise KickChatError(
            "No token found. Run `kick-chat login` first, or pass --token / set KICK_ACCESS_TOKEN.", code="NO_TOKEN"
        )
    return ChatClient(access_token=token)


def _add_common(p: argparse.ArgumentParser) -> None:
    p.add_argument("--token", help="OAuth access token (or env KICK_ACCESS_TOKEN)")
    p.add_argument("--token-file", default=str(DEFAULT_TOKEN_FILE), help="where `login` saved your tokens")


def make_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="kick-chat", description="Kick.com live chat from your terminal.")
    p.add_argument("--version", action="version", version=f"kick-live-chat {__version__}")
    sub = p.add_subparsers(dest="cmd", required=True)

    w = sub.add_parser("watch", help="print chat in real time")
    w.add_argument("channels", nargs="+")
    w.add_argument("--json", action="store_true", help="one JSON object per line")
    w.add_argument("--no-color", action="store_true")
    w.add_argument(
        "--events",
        default="",
        help="also print these events, comma separated (e.g. ban,kicks_gifted,subscription) or 'all'",
    )
    w.add_argument("--log", metavar="DB", help="also write everything to this SQLite file")
    w.add_argument("--max", type=int, default=0, help="stop after N lines (0 = never)")
    _add_common(w)

    s = sub.add_parser("send", help="send a chat message (needs chat:write)")
    s.add_argument("channel")
    s.add_argument("text", nargs="+")
    _add_common(s)

    for name, hlp in (("timeout", "time a user out"), ("ban", "ban a user"), ("unban", "lift a ban or timeout")):
        t = sub.add_parser(name, help=hlp)
        t.add_argument("channel")
        t.add_argument("user")
        if name == "timeout":
            t.add_argument("duration", help='minutes or e.g. "30s", "10m", "2h", "1d"')
        if name != "unban":
            t.add_argument("--reason")
        _add_common(t)

    i = sub.add_parser("info", help="public info about a channel (no token needed)")
    i.add_argument("channel")
    i.add_argument("--json", action="store_true")

    lg = sub.add_parser("login", help="OAuth login in your browser; saves tokens for the other commands")
    lg.add_argument("--client-id", default=os.environ.get("KICK_CLIENT_ID"))
    lg.add_argument("--client-secret", default=os.environ.get("KICK_CLIENT_SECRET"))
    lg.add_argument("--redirect-uri", default="http://localhost:8765/callback")
    lg.add_argument("--scopes", default="bot", help="'moderator', 'bot' or a space/comma separated list of scopes")
    lg.add_argument("--token-file", default=str(DEFAULT_TOKEN_FILE))
    lg.add_argument("--no-browser", action="store_true")

    sv = sub.add_parser(
        "serve", help="relay chat events as SSE / WebSocket for OBS overlays (needs the [server] extra)"
    )
    sv.add_argument("channels", nargs="+")
    sv.add_argument("--host", default="127.0.0.1")
    sv.add_argument("--port", type=int, default=8000)
    sv.add_argument("--secret", help="require ?token=SECRET on /events and /ws")
    sv.add_argument(
        "--events",
        default="message,kicks_gifted,subscription,gifted_subscriptions,host,reward_redeemed,ban,live,offline",
    )
    _add_common(sv)
    return p


def _scopes(spec: str) -> list[str]:
    if spec == "moderator":
        return list(MODERATOR_SCOPES)
    if spec == "bot":
        return list(BOT_SCOPES)
    return [s for s in spec.replace(",", " ").split() if s]


async def _watch(args: argparse.Namespace) -> int:
    client = _build_client(args)
    color = sys.stdout.isatty() and not args.no_color and not os.environ.get("NO_COLOR")
    count = 0
    done = asyncio.Event()
    show_channel = len(args.channels) > 1

    def out(event: str, payload: Any) -> None:
        nonlocal count
        if args.json:
            print(json.dumps({"event": event, "data": to_jsonable(payload)}, ensure_ascii=False), flush=True)
        elif event == "message":
            print(format_message(payload, color=color, show_channel=show_channel), flush=True)
        else:
            print(_color(f"* {event}: {json.dumps(to_jsonable(payload), ensure_ascii=False)}", "90", color), flush=True)
        count += 1
        if args.max and count >= args.max:
            done.set()

    client.on("message", lambda m: out("message", m))
    from .client import EVENTS

    wanted = (
        [
            e
            for e in EVENTS
            if e
            not in ("message", "raw", "connecting", "connect", "ready", "reconnect", "close", "error", "join", "part")
        ]
        if args.events == "all"
        else [e for e in args.events.split(",") if e]
    )
    for ev in wanted:
        client.on(ev, lambda p, ev=ev: out(ev, p))
    client.on("error", lambda e: print(_color(f"! {e}", "31", color), file=sys.stderr, flush=True))
    client.on("join", lambda c: print(_color(f"* joined #{c}", "90", color), file=sys.stderr, flush=True))

    logger = None
    if args.log:
        from .storage import ChatLogger

        logger = ChatLogger(args.log).attach(client)
        await logger.start()
    try:
        await client.connect()
        await client.join_all(args.channels)
        waiter = asyncio.ensure_future(done.wait())
        closed = asyncio.ensure_future(client.run_forever())
        await asyncio.wait({waiter, closed}, return_when=asyncio.FIRST_COMPLETED)
        for f in (waiter, closed):
            f.cancel()
    finally:
        await client.close()
        if logger:
            await logger.close()
    return 0


async def _login(args: argparse.Namespace) -> int:
    if not args.client_id or not args.client_secret:
        print(
            "error: --client-id and --client-secret (or KICK_CLIENT_ID / KICK_CLIENT_SECRET) are required.\nCreate an app at https://kick.com/settings/developer",
            file=sys.stderr,
        )
        return 2
    tokens = await login_interactive(
        client_id=args.client_id, client_secret=args.client_secret, scopes=_scopes(args.scopes), redirect_uri=args.redirect_uri,
        open_browser=not args.no_browser, on_url=lambda u: print(f"Open this URL to log in:\n{u}\n", file=sys.stderr),
    )  # fmt: skip
    FileTokenStore(args.token_file).save(tokens)
    print(f"Logged in. Tokens saved to {args.token_file} (scopes: {' '.join(tokens.scopes) or 'unknown'}).")
    if tokens.refresh_token:
        print("Tip: export KICK_CLIENT_ID and KICK_CLIENT_SECRET so the CLI can refresh the token by itself.")
    return 0


async def _run(args: argparse.Namespace) -> int:
    if args.cmd == "watch":
        return await _watch(args)
    if args.cmd == "login":
        return await _login(args)
    if args.cmd == "info":
        from .webapi import KickWebApi

        ch = await KickWebApi().get_channel(args.channel)
        if args.json:
            print(json.dumps(to_jsonable(ch), indent=2, ensure_ascii=False))
        else:
            state = (
                f"LIVE ({ch.viewer_count} viewers) - {ch.title or ''} [{ch.category or '?'}]"
                if ch.is_live
                else "offline"
            )
            print(
                f"{ch.username or ch.slug}: {state}\nfollowers: {ch.followers_count}  chatroom: {ch.chatroom_id}  user id: {ch.user_id}"
            )
        return 0
    if args.cmd == "serve":
        from .server import EventHub, attach_client, create_app, serve

        client = _build_client(args)
        hub = EventHub()
        attach_client(hub, client, [e for e in args.events.split(",") if e])
        await client.connect()
        await client.join_all(args.channels)
        app = create_app(hub=hub, token=args.secret)
        print(f"Relay on http://{args.host}:{args.port}  (SSE: /events, WebSocket: /ws)", file=sys.stderr)
        loop = asyncio.get_running_loop()
        await loop.run_in_executor(None, serve, app, args.host, args.port)
        return 0

    client = _build_client(args, need_token=True)
    async with client:
        if args.cmd == "send":
            r = await client.say(args.channel, " ".join(args.text))
            print("sent" if r.is_sent else "not sent", r.message_id)
        elif args.cmd == "timeout":
            r2 = await client.timeout(args.channel, args.user, args.duration, reason=args.reason)
            print(f"timed out {args.user} for {r2.duration_minutes} min")
        elif args.cmd == "ban":
            await client.ban(args.channel, args.user, reason=args.reason)
            print(f"banned {args.user}")
        elif args.cmd == "unban":
            await client.unban(args.channel, args.user)
            print(f"unbanned {args.user}")
    return 0


def main(argv: Sequence[str] | None = None) -> int:
    args = make_parser().parse_args(argv)
    try:
        return asyncio.run(_run(args))
    except KickChatError as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":  # pragma: no cover
    sys.exit(main())
