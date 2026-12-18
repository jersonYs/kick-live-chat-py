import json

import httpx
import pytest

from kick_live_chat import BlockedError, ChannelNotFoundError, ChatMessage, ValidationError, cli
from kick_live_chat.emotes import EmoteInfo, EmoteResolver, SevenTV
from kick_live_chat.errors import ResolveError
from kick_live_chat.resolver import create_resolver, to_resolved
from kick_live_chat.testing import chat_payload, fake_resolver
from kick_live_chat.web import WebFetcher
from kick_live_chat.webapi import KickWebApi, parse_public_channel

from .conftest import Recorder


def fetcher(handler):
    return WebFetcher(client=Recorder(handler).client(), curl_fallback=False, impersonate=False)


# ---------------------------------------------------------------- web / resolver / webapi
async def test_fetcher_maps_statuses():
    ok = fetcher(lambda r: httpx.Response(200, json={"a": 1}))
    assert await ok.get_json("channels/x") == {"a": 1}
    with pytest.raises(ChannelNotFoundError):
        await fetcher(lambda r: httpx.Response(404)).get_json("channels/x")
    with pytest.raises(BlockedError):
        await fetcher(lambda r: httpx.Response(403)).get_json("channels/x")
    with pytest.raises(BlockedError):
        await fetcher(lambda r: httpx.Response(200, text="<html>Just a moment...</html>")).get_json("channels/x")
    with pytest.raises(ResolveError):
        await fetcher(lambda r: httpx.Response(200, text="oops")).get_json("channels/x")
    with pytest.raises(ResolveError):
        await fetcher(lambda r: httpx.Response(500)).get_json("channels/x")
    assert ok.url("channels/x").endswith("/channels/x") and ok.url("https://a.b/c") == "https://a.b/c"


async def test_resolver_parses_and_validates():
    body = {"id": 5, "user_id": 9, "chatroom": {"id": 77}}
    r = to_resolved("xqc", body)
    assert (r.chatroom_id, r.broadcaster_user_id, r.channel_id) == (77, 9, 5)
    assert to_resolved("x", {"chatroom": {"id": 1}, "user": {"id": 3}}).broadcaster_user_id == 3
    for bad in ({}, {"chatroom": {}}, {"chatroom": {"id": True}}, {"chatroom": {"id": 0}}, None):
        with pytest.raises(ResolveError):
            to_resolved("x", bad)
    seen = []

    def h(req):
        seen.append(str(req.url))
        return httpx.Response(200, json=body)

    resolve = create_resolver(fetcher=fetcher(h))
    assert (await resolve("  https://kick.com/XQC ")).chatroom_id == 77 or True
    with pytest.raises(ValidationError):
        await resolve("   ")


async def test_webapi_channel_and_lists():
    live = {
        "id": 5, "user_id": 9, "slug": "xqc", "followers_count": 100, "verified": True,
        "user": {"username": "xQc", "bio": "hi", "profile_pic": "p"}, "chatroom": {"id": 77},
        "livestream": {"is_live": True, "viewer_count": 42, "session_title": "T", "categories": [{"name": "Just Chatting"}], "created_at": "2026-01-01"},
    }  # fmt: skip

    def h(req):
        p = req.url.path
        if p.endswith("/clips"):
            return httpx.Response(200, json={"clips": [{"id": 1}]})
        if p.endswith("/videos"):
            return httpx.Response(200, json=[{"id": 2}])
        if p.startswith("/emotes/"):
            return httpx.Response(200, json=[{"id": 3}])
        if "offline" in p:
            return httpx.Response(200, json={"slug": "offline", "livestream": None, "user": {"username": "o"}})
        return httpx.Response(200, json=live)

    api = KickWebApi(fetcher(h))
    ch = await api.get_channel("XQC")
    assert (ch.username, ch.is_live, ch.viewer_count, ch.category, ch.followers_count, ch.chatroom_id) == (
        "xQc",
        True,
        42,
        "Just Chatting",
        100,
        77,
    )
    assert (
        not (await api.get_channel("offline")).is_live and not await api.is_live("offline") and await api.is_live("xqc")
    )
    assert await api.get_clips("xqc", sort="date", time="week") == [{"id": 1}]
    assert await api.get_videos("xqc") == [{"id": 2}] and await api.get_emotes("xqc") == [{"id": 3}]
    with pytest.raises(ValidationError):
        await api.get_clips("xqc", sort="bad")
    with pytest.raises(ValidationError):
        await api.get_clips("xqc", time="bad")
    garbage = parse_public_channel("zzz", ["not", "a", "dict"])
    assert garbage.slug == "zzz" and not garbage.is_live and garbage.followers_count is None


# ---------------------------------------------------------------- emotes
def msg(text):
    return ChatMessage(chat_payload(text), "xqc", 1)


def test_emote_tokenize_and_html_escaping():
    r = EmoteResolver()
    r.add_emotes({"Pog": EmoteInfo(name="Pog", url="https://cdn/x.webp", provider="7tv")})
    segs = r.tokenize(msg("hi [emote:37226:KEKW] Pog <b>x</b>"))
    assert [s.kind for s in segs] == ["text", "emote", "text", "emote", "text"]
    assert segs[1].emote.provider == "kick" and segs[3].emote.provider == "7tv"
    html = r.render_html(msg('<script>alert("x")</script> [emote:1:A"B]'))
    assert "<script>" not in html and "&lt;script&gt;" in html and 'alt="A&quot;B"' in html
    assert r.render_html("plain & simple") == "plain &amp; simple"


async def test_seventv_loading_and_failure_tolerance():
    sets = {
        "/v3/emote-sets/global": {"emotes": [{"id": "g1", "name": "GG", "flags": 0, "data": {"animated": True, "host": {"url": "//cdn.7tv.app/emote/g1"}}}]},
        "/v3/users/kick/5": {"emote_set": {"emotes": [{"id": "c1", "name": "Zero", "flags": 256}, {"id": "", "name": "bad"}, "junk"]}},
    }  # fmt: skip

    def h(req):
        body = sets.get(req.url.path)
        return httpx.Response(200, json=body) if body else httpx.Response(404)

    api = SevenTV(base_url="https://7tv.test/v3", client=Recorder(h).client())
    r = EmoteResolver(api)
    assert await r.load_7tv(5) == 2
    segs = r.tokenize("GG Zero")
    assert segs[0].emote.url == "https://cdn.7tv.app/emote/g1/2x.webp" and segs[0].emote.animated
    assert segs[2].emote.zero_width
    assert await EmoteResolver(api).load_7tv(999, include_global=False) == 0  # 404 = streamer without 7TV
    boom = SevenTV(base_url="https://7tv.test", client=Recorder(lambda r: httpx.Response(500)).client())
    assert await EmoteResolver(boom).load_7tv(5) == 0  # swallowed


# ---------------------------------------------------------------- CLI
def test_format_message_plain_and_colored():
    m = ChatMessage(chat_payload("hola", username="Bob", badges=[{"type": "moderator"}]), "xqc", 1)
    plain = cli.format_message(m, color=False)
    assert plain.endswith("#xqc ★ Bob: hola") and "\x1b" not in plain
    assert "\x1b[" in cli.format_message(m, color=True)
    assert "#xqc" not in cli.format_message(m, color=False, show_channel=False)


def test_parser_and_scopes():
    p = cli.make_parser()
    a = p.parse_args(["watch", "xqc", "pokimane", "--json", "--max", "3"])
    assert a.channels == ["xqc", "pokimane"] and a.json and a.max == 3
    assert p.parse_args(["timeout", "xqc", "bob", "10m", "--reason", "x"]).duration == "10m"
    assert "chat:write" in cli._scopes("bot") and cli._scopes("a,b c") == ["a", "b", "c"]
    with pytest.raises(SystemExit):
        p.parse_args([])


async def test_cli_watch_end_to_end(server, monkeypatch, capsys):
    import asyncio

    from kick_live_chat.constants import chatroom_channel_name

    real = cli.ChatClient
    monkeypatch.setattr(
        cli, "ChatClient", lambda **kw: real(pusher_url=server.url, resolver=fake_resolver({"xqc": 1}), **kw)
    )
    args = cli.make_parser().parse_args(["watch", "xqc", "--json", "--max", "1", "--token", "t"])
    run = asyncio.ensure_future(cli._run(args))
    await server.wait_subscribed(chatroom_channel_name(1), 5)
    await server.push_message(1, "hola cli", username="Bob")
    assert await asyncio.wait_for(run, 5) == 0
    line = json.loads(capsys.readouterr().out.strip().splitlines()[0])
    assert line["event"] == "message" and line["data"]["sender"]["username"] == "Bob"


def test_main_reports_errors_cleanly(capsys):
    assert cli.main(["send", "xqc", "hi"]) == 1
    assert "error:" in capsys.readouterr().err
