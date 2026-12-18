import asyncio
import hashlib
import json
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest

from kick_live_chat import (
    AuthError,
    FileTokenStore,
    KickApi,
    KickApiError,
    KickConnectionError,
    KickPermissionError,
    MemoryTokenStore,
    NotFoundError,
    OAuthTokens,
    RateLimitError,
    RequestTimeoutError,
    TokenManager,
    ValidationError,
    build_authorize_url,
    exchange_code,
    generate_pkce,
    login_interactive,
    refresh_access_token,
)
from kick_live_chat.auth import parse_token_response
from kick_live_chat.http import kick_request, parse_retry_after
from kick_live_chat.send_queue import SendQueue

from .conftest import Recorder


def resp(status=200, **body):
    return httpx.Response(status, json=body)


# ---------------------------------------------------------------- http
async def test_kick_request_maps_errors():
    for status, exc in ((401, AuthError), (403, KickPermissionError), (404, NotFoundError), (500, KickApiError)):
        rec = Recorder(lambda r, s=status: resp(s, message="nope"))
        with pytest.raises(exc) as e:
            await kick_request("GET", "https://x/y", client=rec.client(), what="do it", scope="chat:write")
        assert "do it" in str(e.value)
    rec = Recorder(lambda r: resp(403))
    with pytest.raises(KickPermissionError) as e:
        await kick_request("GET", "https://x", client=rec.client(), what="w", scope="moderation:ban")
    assert e.value.missing_scope == "moderation:ban" and "moderation:ban" in str(e.value)


async def test_retries_429_always_and_5xx_only_when_idempotent():
    calls = []

    def handler(r):
        calls.append(1)
        return (
            httpx.Response(429, headers={"retry-after": "0"}, json={}) if len(calls) < 3 else resp(200, data={"ok": 1})
        )

    res = await kick_request("POST", "https://x", client=Recorder(handler).client(), retries=2)
    assert res.data == {"ok": 1} and len(calls) == 3

    n = []
    rec = Recorder(lambda r: (n.append(1), resp(503))[1])
    with pytest.raises(KickApiError):
        await kick_request("POST", "https://x", client=rec.client(), retries=2)
    assert len(n) == 1  # non-idempotent POST is not replayed on 503

    n.clear()
    ok = Recorder(lambda r: (n.append(1), resp(503) if len(n) < 2 else resp(200, data=5))[1])
    assert (await kick_request("GET", "https://x", client=ok.client(), retries=2, idempotent=True)).data == 5


async def test_gives_up_on_rate_limit_after_retries_and_long_retry_after():
    rec = Recorder(lambda r: httpx.Response(429, headers={"retry-after": "0"}, json={}))
    with pytest.raises(RateLimitError):
        await kick_request("GET", "https://x", client=rec.client(), retries=1)
    assert len(rec.requests) == 2
    rec2 = Recorder(lambda r: httpx.Response(429, headers={"retry-after": "999"}, json={}))
    with pytest.raises(RateLimitError) as e:
        await kick_request("GET", "https://x", client=rec2.client(), retries=3)
    assert len(rec2.requests) == 1 and e.value.retry_after == 999


async def test_network_and_timeout_errors_are_typed():
    def boom(r):
        raise httpx.ConnectError("down")

    with pytest.raises(KickConnectionError):
        await kick_request("GET", "https://x", client=Recorder(boom).client())

    def slow(r):
        raise httpx.ReadTimeout("slow")

    with pytest.raises(RequestTimeoutError):
        await kick_request("GET", "https://x", client=Recorder(slow).client())


def test_parse_retry_after():
    assert parse_retry_after("5") == 5 and parse_retry_after(None) is None and parse_retry_after("junk") is None
    assert parse_retry_after("Wed, 21 Oct 2015 07:28:00 GMT") == 0


# ---------------------------------------------------------------- send queue
async def test_send_queue_spaces_tasks_and_isolates_failures():
    q = SendQueue(0.05, max_size=3)
    starts = []

    async def ok(i):
        starts.append(asyncio.get_running_loop().time())
        return i

    async def bad():
        raise ValueError("x")

    r = await asyncio.gather(
        q.schedule(lambda: ok(1)), q.schedule(bad), q.schedule(lambda: ok(3)), return_exceptions=True
    )
    assert r[0] == 1 and isinstance(r[1], ValueError) and r[2] == 3
    assert starts[1] - starts[0] >= 0.09  # the failed task in between still took its slot


async def test_send_queue_full_and_clear():
    from kick_live_chat import QueueFullError

    q = SendQueue(10, max_size=2)

    async def never():
        await asyncio.sleep(10)

    t1 = asyncio.ensure_future(q.schedule(never))
    await asyncio.sleep(0.01)
    t2 = asyncio.ensure_future(q.schedule(never))
    t3 = asyncio.ensure_future(q.schedule(never))
    await asyncio.sleep(0.01)
    with pytest.raises(QueueFullError):
        await q.schedule(never)
    q.clear()
    await asyncio.sleep(0.01)
    assert all(t.cancelled() or t.done() for t in (t1, t2, t3))


# ---------------------------------------------------------------- KickApi
async def test_get_channels_parses_and_hides_stream_key():
    body = {
        "data": [
            {
                "broadcaster_user_id": 5,
                "slug": "x",
                "stream_title": "T",
                "channel_description": "D",
                "category": {"id": 2, "name": "Chatting"},
                "stream": {"is_live": True, "viewer_count": 10, "key": "SECRET", "url": "rtmp://"},
                "active_subscribers_count": 3,
            }
        ]
    }
    rec = Recorder(lambda r: httpx.Response(200, json=body))
    api = KickApi(tokens="t", http_client=rec.client())
    ch = (await api.get_channels(slugs=["x", "y"]))[0]
    assert (
        ch.stream.is_live
        and ch.stream.viewer_count == 10
        and ch.category.name == "Chatting"
        and ch.active_subscribers_count == 3
    )
    assert "SECRET" not in repr(ch)
    assert rec.requests[0].url.query == b"slug=x&slug=y"
    with pytest.raises(ValidationError):
        await api.get_channels(slugs=["a"], ids=[1])
    with pytest.raises(ValidationError):
        await api.get_channels(slugs=["x"] * 51)


async def test_token_provider_refresh_on_401():
    tokens = iter(["old", "new"])
    rec = Recorder(
        lambda r: (
            resp(200, data={"is_sent": True, "message_id": "1"})
            if r.headers["authorization"] == "Bearer new"
            else resp(401)
        )
    )
    api = KickApi(tokens=lambda: next(tokens), http_client=rec.client())
    assert await api.say(content="hi", broadcaster_user_id=1) == (True, "1")
    assert [r.headers["authorization"] for r in rec.requests] == ["Bearer old", "Bearer new"]


async def test_no_token_raises_before_any_request():
    rec = Recorder()
    with pytest.raises(AuthError, match="access_token"):
        await KickApi(http_client=rec.client()).say(content="x", broadcaster_user_id=1)
    assert rec.requests == []


async def test_event_subscriptions_and_public_key():
    rec = Recorder(
        lambda r: resp(
            200,
            data=[
                {"name": "chat.message.sent", "version": 1, "subscription_id": "s1", "error": ""},
                {"name": "x", "version": 1, "error": "bad"},
            ],
        )
    )
    api = KickApi(tokens="t", http_client=rec.client())
    res = await api.subscribe_events(["chat.message.sent", ("channel.followed", 1)], broadcaster_user_id=9)
    assert rec.body() == {
        "events": [{"name": "chat.message.sent", "version": 1}, {"name": "channel.followed", "version": 1}],
        "method": "webhook",
        "broadcaster_user_id": 9,
    }
    assert res[0].ok and not res[1].ok
    await api.unsubscribe_events(["a", "b"])
    assert rec.requests[-1].method == "DELETE" and rec.requests[-1].url.query == b"id=a&id=b"
    rec2 = Recorder(
        lambda r: resp(200, data={"public_key": "-----BEGIN PUBLIC KEY-----\nabc\n-----END PUBLIC KEY-----"})
    )
    assert "BEGIN" in await KickApi(http_client=rec2.client()).get_public_key()
    assert "authorization" not in rec2.requests[0].headers  # public key needs no token


async def test_rewards_and_redemptions():
    def handler(r):
        p = r.url.path
        if p.endswith("/redemptions") and r.method == "GET":
            return resp(
                200,
                data=[
                    {
                        "reward": {"id": "r1", "title": "Hydrate", "cost": 100},
                        "redemptions": [
                            {"id": "d1", "status": "pending", "user_input": "hi", "redeemer": {"user_id": 7}}
                        ],
                    }
                ],
            )
        if p.endswith("/accept") or p.endswith("/reject"):
            return resp(200, data=[{"id": "d1"}, {"id": "d2", "failed_reason": "already"}])
        if r.method == "POST":
            return resp(200, data={"id": "r9", "title": "New", "cost": 50})
        return resp(200, data=[{"id": "r1", "title": "Hydrate", "cost": 100, "is_enabled": True}])

    rec = Recorder(handler)
    api = KickApi(tokens="t", http_client=rec.client())
    assert (await api.list_rewards())[0].title == "Hydrate"
    assert (await api.create_reward(title="New", cost=50)).id == "r9"
    page = (await api.list_redemptions(status="pending"))[0]
    assert (
        page.reward.id == "r1" and page.redemptions[0].redeemer_user_id == 7 and page.redemptions[0].reward_id == "r1"
    )
    out = await api.accept_redemptions(["d1", "d2"])
    assert out == {"failed": ["d2"], "ok": ["d1"]}
    with pytest.raises(ValidationError):
        await api.reject_redemptions([])
    with pytest.raises(ValidationError):
        await api.update_reward("r1", color="x")
    with pytest.raises(ValidationError):
        await api.create_reward(title="", cost=1)
    with pytest.raises(ValidationError):
        await api.list_redemptions(status="nope")


async def test_livestreams_categories_leaderboard():
    def handler(r):
        p = r.url.path
        if p.endswith("/livestreams/stats"):
            return resp(200, data={"total_count": 1234})
        if p.endswith("/livestreams"):
            return resp(
                200,
                data=[
                    {
                        "broadcaster_user_id": 1,
                        "slug": "a",
                        "viewer_count": 99,
                        "category_id": 5,
                        "category_name": "Just Chatting",
                        "has_mature_content": True,
                    }
                ],
            )
        if p.endswith("/categories"):
            return resp(200, data=[{"id": 5, "name": "Just Chatting", "thumbnail": "t"}])
        return resp(
            200, data={"lifetime": [{"user_id": 1, "username": "Rich", "gifted_amount": 500, "rank": 1}], "month": []}
        )

    rec = Recorder(handler)
    api = KickApi(tokens="t", http_client=rec.client())
    ls = await api.get_livestreams(category_id=5, limit=10, sort="viewer_count", language="es")
    assert ls[0].viewer_count == 99 and ls[0].category.name == "Just Chatting" and ls[0].has_mature_content
    q = rec.requests[0].url.params
    assert (q["category_id"], q["limit"], q["sort"], q["language"]) == ("5", "10", "viewer_count", "es")
    assert await api.get_livestream_stats() == 1234
    assert (await api.search_categories("chat"))[0].id == 5
    lb = await api.get_kicks_leaderboard(top=5)
    assert lb["lifetime"][0].gifted_amount == 500 and lb["month"] == []
    with pytest.raises(ValidationError):
        await api.get_livestreams(sort="random")
    with pytest.raises(ValidationError):
        await api.get_kicks_leaderboard(top=1000)


async def test_update_channel_validation_and_introspect():
    rec = Recorder(
        lambda r: resp(200, data={"active": True, "scope": "chat:write user:read", "exp": 2000000000, "client_id": "c"})
    )
    api = KickApi(tokens="t", http_client=rec.client())
    await api.update_channel(stream_title="  Hola  ", category_id=3)
    assert rec.body() == {"stream_title": "Hola", "category_id": 3} and rec.requests[0].method == "PATCH"
    with pytest.raises(ValidationError):
        await api.update_channel()
    info = await api.introspect()
    assert info.active and info.scopes == ("chat:write", "user:read") and info.expires_at == 2000000000


# ---------------------------------------------------------------- auth
def test_pkce_and_authorize_url():
    p = generate_pkce()
    import base64

    assert p.challenge == base64.urlsafe_b64encode(hashlib.sha256(p.verifier.encode()).digest()).rstrip(b"=").decode()
    assert 43 <= len(p.verifier) <= 128
    url = build_authorize_url(
        client_id="c",
        redirect_uri="http://localhost/cb",
        scopes=["chat:write", "user:read"],
        state="s",
        code_challenge="x",
    )
    q = parse_qs(urlsplit(url).query)
    assert (
        urlsplit(url).path == "/oauth/authorize"
        and q["scope"] == ["chat:write user:read"]
        and q["code_challenge_method"] == ["S256"]
    )
    with pytest.raises(ValidationError):
        build_authorize_url(client_id="c", redirect_uri="r", scopes=[], state="s", code_challenge="x")


def test_parse_token_response():
    t = parse_token_response({"access_token": "a", "refresh_token": "r", "expires_in": 100, "scope": "a b,c"}, now=1000)
    assert t.expires_at == 1100 and t.scopes == ["a", "b", "c"] and t.refresh_token == "r"
    with pytest.raises(AuthError):
        parse_token_response({})


async def test_exchange_and_refresh_send_form_bodies():
    rec = Recorder(lambda r: resp(200, access_token="AT", refresh_token="RT", expires_in=3600))
    t = await exchange_code(
        client_id="c",
        client_secret="s",
        redirect_uri="http://x/cb",
        code="CODE",
        code_verifier="V",
        client=rec.client(),
    )
    form = parse_qs(rec.requests[0].content.decode())
    assert (
        form["grant_type"] == ["authorization_code"]
        and form["code"] == ["CODE"]
        and form["code_verifier"] == ["V"]
        and t.access_token == "AT"
    )
    await refresh_access_token(client_id="c", client_secret="s", refresh_token="RT", client=rec.client())
    assert parse_qs(rec.requests[-1].content.decode())["grant_type"] == ["refresh_token"]
    bad = Recorder(lambda r: resp(400, error="invalid_grant"))
    with pytest.raises(AuthError, match="invalid_grant|already used"):
        await refresh_access_token(client_id="c", client_secret="s", refresh_token="x", client=bad.client())


async def test_token_manager_single_flight_refresh_and_persistence(tmp_path):
    calls = []

    async def handler_async():
        pass

    def handler(r):
        calls.append(parse_qs(r.content.decode())["refresh_token"][0])
        return resp(200, access_token=f"A{len(calls)}", refresh_token=f"R{len(calls)}", expires_in=3600)

    rec = Recorder(handler)
    store = FileTokenStore(tmp_path / "sub" / "tokens.json")
    seen = []
    mgr = TokenManager(
        access_token="old",
        refresh_token="R0",
        expires_at=1,
        client_id="c",
        client_secret="s",
        store=store,
        on_tokens=seen.append,
        http_client=rec.client(),
    )
    tokens = await asyncio.gather(*(mgr.get_access_token() for _ in range(5)))
    assert tokens == ["A1"] * 5 and calls == ["R0"]  # one refresh for five concurrent callers
    saved = store.load()
    assert saved.access_token == "A1" and saved.refresh_token == "R1" and seen[0].access_token == "A1"
    assert oct(store.path.stat().st_mode & 0o777) == "0o600"
    # A fresh manager picks the rotated tokens up from the store.
    mgr2 = TokenManager(store=store, client_id="c", client_secret="s", http_client=rec.client())
    assert await mgr2.get_access_token() == "A1"


async def test_token_manager_keeps_valid_token_when_refresh_fails():
    import time

    rec = Recorder(lambda r: resp(500))
    mgr = TokenManager(
        access_token="still",
        refresh_token="R",
        expires_at=time.time() + 30,
        client_id="c",
        client_secret="s",
        refresh_skew=60,
        http_client=rec.client(),
    )
    assert await mgr.get_access_token() == "still"
    dead = TokenManager(
        access_token="dead",
        refresh_token="R",
        expires_at=time.time() - 5,
        client_id="c",
        client_secret="s",
        http_client=rec.client(),
    )
    with pytest.raises(KickApiError):
        await dead.get_access_token()
    plain = TokenManager(access_token="x")
    assert await plain.get_access_token() == "x"
    with pytest.raises(AuthError):
        await plain.refresh()


def test_stores(tmp_path):
    t = OAuthTokens(access_token="a", refresh_token="r", expires_at=5.0, scopes=["x"])
    m = MemoryTokenStore()
    m.save(t)
    assert m.load() is t
    f = FileTokenStore(tmp_path / "t.json")
    assert f.load() is None
    f.save(t)
    assert f.load() == t
    f.path.write_text("{not json")
    with pytest.raises(AuthError, match="corrupt"):
        f.load()
    f.delete()
    f.delete()
    assert not f.path.exists()


async def test_api_uses_token_manager_and_refreshes_on_401():
    refreshed = []

    def api_handler(r):
        return resp(200, data=[]) if r.headers.get("authorization") == "Bearer NEW" else resp(401)

    rec_api = Recorder(api_handler)
    rec_tok = Recorder(
        lambda r: (refreshed.append(1), resp(200, access_token="NEW", refresh_token="R2", expires_in=3600))[1]
    )
    mgr = TokenManager(
        access_token="OLD", refresh_token="R1", client_id="c", client_secret="s", http_client=rec_tok.client()
    )
    api = KickApi(tokens=mgr, http_client=rec_api.client())
    assert await api.get_users() == []
    assert refreshed == [1]


async def test_login_interactive_full_flow_and_state_check():
    token_rec = Recorder(lambda r: resp(200, access_token="AT", refresh_token="RT", expires_in=60, scope="chat:write"))
    urls: list[str] = []
    task = asyncio.ensure_future(
        login_interactive(
            client_id="cid",
            client_secret="sec",
            redirect_uri="http://127.0.0.1:0/callback",
            open_browser=False,
            on_url=urls.append,
            client=token_rec.client(),
        )
    )
    while not urls:
        await asyncio.sleep(0.01)
    q = parse_qs(urlsplit(urls[0]).query)
    u = urlsplit(q["redirect_uri"][0])

    async def hit(path):
        reader, writer = await asyncio.open_connection(u.hostname, u.port)
        writer.write(f"GET {path} HTTP/1.1\r\nHost: x\r\n\r\n".encode())
        await writer.drain()
        data = await reader.read()
        writer.close()
        return data.decode()

    assert "404" in await hit("/other")
    ok = await hit(f"/callback?code=THECODE&state={q['state'][0]}")
    assert "200 OK" in ok
    tokens = await asyncio.wait_for(task, 5)
    assert tokens.access_token == "AT"
    form = parse_qs(token_rec.requests[0].content.decode())
    assert (
        form["code"] == ["THECODE"] and form["client_id"] == ["cid"] and form["redirect_uri"] == [q["redirect_uri"][0]]
    )

    # wrong state is rejected and never reaches the token endpoint
    urls.clear()
    token_rec.requests.clear()
    task = asyncio.ensure_future(
        login_interactive(
            client_id="c",
            client_secret="s",
            redirect_uri="http://127.0.0.1:0/callback",
            open_browser=False,
            on_url=urls.append,
            client=token_rec.client(),
        )
    )
    while not urls:
        await asyncio.sleep(0.01)
    q = parse_qs(urlsplit(urls[0]).query)
    u = urlsplit(q["redirect_uri"][0])
    assert "400" in await hit("/callback?code=X&state=WRONG")
    with pytest.raises(AuthError, match="State mismatch"):
        await asyncio.wait_for(task, 5)
    assert token_rec.requests == []


async def test_login_interactive_rejects_non_local_redirect():
    with pytest.raises(ValidationError):
        await login_interactive(client_id="c", client_secret="s", redirect_uri="https://evil.example/cb")


def test_json_roundtrip_of_tokens():
    t = OAuthTokens(access_token="a")
    assert OAuthTokens.from_dict(json.loads(json.dumps(t.to_dict()))) == t
