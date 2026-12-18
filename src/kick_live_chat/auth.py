"""OAuth 2.1 + PKCE helpers, a self-refreshing :class:`TokenManager`, token stores and an interactive
browser login (``login_interactive``) that runs the local callback server for you."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import inspect
import json
import os
import secrets
import tempfile
import time
import webbrowser
from collections.abc import Awaitable, Callable
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Protocol, runtime_checkable
from urllib.parse import parse_qs, urlsplit

import httpx

from .constants import DEFAULT_HTTP_TIMEOUT, KICK_OAUTH_BASE
from .errors import AuthError, KickApiError, ValidationError
from .http import kick_request

#: Every scope Kick's official API defines.
KICK_SCOPES: dict[str, str] = {
    "user_read": "user:read",
    "channel_read": "channel:read",
    "channel_write": "channel:write",
    "chat_write": "chat:write",
    "streamkey_read": "streamkey:read",
    "events_subscribe": "events:subscribe",
    "moderation_ban": "moderation:ban",
    "moderation_chat_message_manage": "moderation:chat_message:manage",
    "kicks_read": "kicks:read",
    "channel_rewards_read": "channel:rewards:read",
    "channel_rewards_write": "channel:rewards:write",
}

#: Handy bundle: read channel data, send chat, ban/timeout and delete messages.
MODERATOR_SCOPES: list[str] = [
    "user:read",
    "channel:read",
    "chat:write",
    "moderation:ban",
    "moderation:chat_message:manage",
]

#: Everything a full bot needs, including webhooks, rewards and Kicks.
BOT_SCOPES: list[str] = [
    *MODERATOR_SCOPES,
    "events:subscribe",
    "channel:rewards:read",
    "channel:rewards:write",
    "kicks:read",
]


@dataclass(slots=True)
class OAuthTokens:
    access_token: str
    token_type: str = "Bearer"
    refresh_token: str | None = None
    #: Epoch **seconds** when the access token expires.
    expires_at: float | None = None
    refresh_expires_at: float | None = None
    scopes: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> OAuthTokens:
        if not isinstance(d, dict) or not isinstance(d.get("access_token"), str):
            raise ValidationError("Stored tokens have no access_token.")
        return cls(
            access_token=d["access_token"],
            token_type=str(d.get("token_type") or "Bearer"),
            refresh_token=d.get("refresh_token") or None,
            expires_at=d.get("expires_at"),
            refresh_expires_at=d.get("refresh_expires_at"),
            scopes=[str(s) for s in d.get("scopes") or []],
        )


@dataclass(frozen=True, slots=True)
class Pkce:
    verifier: str
    challenge: str
    method: str = "S256"


def _b64url(b: bytes) -> str:
    return base64.urlsafe_b64encode(b).rstrip(b"=").decode("ascii")


def generate_pkce() -> Pkce:
    verifier = _b64url(secrets.token_bytes(48))  # 64 chars, within RFC 7636's 43-128
    return Pkce(verifier=verifier, challenge=_b64url(hashlib.sha256(verifier.encode("ascii")).digest()))


def generate_state() -> str:
    return _b64url(secrets.token_bytes(16))


def build_authorize_url(
    *,
    client_id: str,
    redirect_uri: str,
    scopes: list[str],
    state: str,
    code_challenge: str,
    oauth_base_url: str = KICK_OAUTH_BASE,
) -> str:
    """URL to send the user to so they can approve your app. Verify ``state`` when they come back."""
    if not (client_id and redirect_uri and state and code_challenge):
        raise ValidationError("build_authorize_url needs client_id, redirect_uri, state and code_challenge.")
    if not scopes:
        raise ValidationError("build_authorize_url needs at least one scope.")
    from urllib.parse import urlencode

    q = urlencode(
        {
            "response_type": "code",
            "client_id": client_id,
            "redirect_uri": redirect_uri,
            "scope": " ".join(scopes),
            "code_challenge": code_challenge,
            "code_challenge_method": "S256",
            "state": state,
        }
    )
    return f"{oauth_base_url.rstrip('/')}/oauth/authorize?{q}"


def parse_token_response(payload: Any, now: float | None = None) -> OAuthTokens:
    now = time.time() if now is None else now
    r = payload if isinstance(payload, dict) else {}
    access = r.get("access_token")
    if not isinstance(access, str) or not access:
        raise AuthError("Kick's token endpoint answered without an access_token.", code="BAD_TOKEN_RESPONSE")

    def positive(v: Any) -> float | None:
        try:
            f = float(v)
        except (TypeError, ValueError):
            return None
        return f if f > 0 else None

    expires_in, refresh_in = positive(r.get("expires_in")), positive(r.get("refresh_expires_in"))
    scope = r.get("scope")
    return OAuthTokens(
        access_token=access,
        refresh_token=r["refresh_token"] if isinstance(r.get("refresh_token"), str) and r["refresh_token"] else None,
        token_type=r["token_type"] if isinstance(r.get("token_type"), str) else "Bearer",
        expires_at=now + expires_in if expires_in else None,
        refresh_expires_at=now + refresh_in if refresh_in else None,
        scopes=[s for s in scope.replace(",", " ").split() if s] if isinstance(scope, str) else [],
    )


async def _token_call(
    form: dict[str, str | None],
    what: str,
    *,
    oauth_base_url: str,
    timeout: float | None,
    client: httpx.AsyncClient | None,
) -> OAuthTokens:
    try:
        res = await kick_request(
            "POST",
            f"{oauth_base_url.rstrip('/')}/oauth/token",
            form=form,
            what=what,
            retries=1,
            idempotent=False,
            client=client,
            timeout=timeout if timeout is not None else DEFAULT_HTTP_TIMEOUT,
        )
        return parse_token_response(res.json)
    except KickApiError as e:
        if e.status in (400, 401):
            raise AuthError(
                f"{e} Check client id/secret, redirect URI, and that the code or refresh token was not already used.",
                status=e.status,
                cause=e,
                code="OAUTH_REJECTED",
            ) from e
        raise
    except AuthError as e:
        if e.status in (400, 401):
            raise AuthError(
                f"{e} Check client id/secret and that the code or refresh token was not already used.",
                status=e.status,
                cause=e,
                code="OAUTH_REJECTED",
            ) from e
        raise


async def exchange_code(
    *,
    client_id: str,
    client_secret: str,
    redirect_uri: str,
    code: str,
    code_verifier: str,
    oauth_base_url: str = KICK_OAUTH_BASE,
    timeout: float | None = None,
    client: httpx.AsyncClient | None = None,
) -> OAuthTokens:
    """Trades the ``code`` Kick sent to your redirect URI for tokens."""
    if not code or not code_verifier:
        raise ValidationError("exchange_code needs `code` and `code_verifier`.")
    return await _token_call(
        {
            "grant_type": "authorization_code",
            "client_id": client_id,
            "client_secret": client_secret,
            "code": code,
            "redirect_uri": redirect_uri,
            "code_verifier": code_verifier,
        },
        "exchange the authorization code",
        oauth_base_url=oauth_base_url,
        timeout=timeout,
        client=client,
    )


async def refresh_access_token(
    *,
    client_id: str,
    client_secret: str,
    refresh_token: str,
    redirect_uri: str | None = None,
    oauth_base_url: str = KICK_OAUTH_BASE,
    timeout: float | None = None,
    client: httpx.AsyncClient | None = None,
) -> OAuthTokens:
    if not refresh_token:
        raise ValidationError("refresh_access_token needs a refresh_token.")
    return await _token_call(
        {
            "grant_type": "refresh_token",
            "client_id": client_id,
            "client_secret": client_secret,
            "refresh_token": refresh_token,
            "redirect_uri": redirect_uri,
        },
        "refresh the access token",
        oauth_base_url=oauth_base_url,
        timeout=timeout,
        client=client,
    )


async def get_app_access_token(
    *,
    client_id: str,
    client_secret: str,
    oauth_base_url: str = KICK_OAUTH_BASE,
    timeout: float | None = None,
    client: httpx.AsyncClient | None = None,
) -> OAuthTokens:
    """App access token (client credentials). Works for public data, not for acting as a user."""
    return await _token_call(
        {"grant_type": "client_credentials", "client_id": client_id, "client_secret": client_secret},
        "get an app access token",
        oauth_base_url=oauth_base_url,
        timeout=timeout,
        client=client,
    )


async def revoke_token(
    token: str,
    hint: str = "access_token",
    *,
    oauth_base_url: str = KICK_OAUTH_BASE,
    timeout: float | None = None,
    client: httpx.AsyncClient | None = None,
) -> None:
    await kick_request(
        "POST",
        f"{oauth_base_url.rstrip('/')}/oauth/revoke",
        query={"token": token, "token_type_hint": hint},
        what="revoke the token",
        retries=1,
        idempotent=True,
        client=client,
        timeout=timeout if timeout is not None else DEFAULT_HTTP_TIMEOUT,
    )


# ---------------------------------------------------------------------------------- stores


@runtime_checkable
class TokenStore(Protocol):
    """Where tokens live between runs. Implement ``load`` / ``save`` for a database, keyring, etc."""

    def load(self) -> OAuthTokens | None: ...

    def save(self, tokens: OAuthTokens) -> None: ...


class MemoryTokenStore:
    def __init__(self, tokens: OAuthTokens | None = None) -> None:
        self.tokens = tokens

    def load(self) -> OAuthTokens | None:
        return self.tokens

    def save(self, tokens: OAuthTokens) -> None:
        self.tokens = tokens


class FileTokenStore:
    """JSON file, written atomically and readable only by you (mode 600 on POSIX)."""

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self.path = Path(path).expanduser()

    def load(self) -> OAuthTokens | None:
        try:
            return OAuthTokens.from_dict(json.loads(self.path.read_text(encoding="utf-8")))
        except FileNotFoundError:
            return None
        except (ValueError, ValidationError) as exc:
            raise AuthError(f"Token file {self.path} is corrupt: {exc}", cause=exc, code="BAD_TOKEN_FILE") from exc

    def save(self, tokens: OAuthTokens) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=self.path.parent, prefix=self.path.name, suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(tokens.to_dict(), f, indent=2)
            try:
                os.chmod(tmp, 0o600)
            except OSError:
                pass
            os.replace(tmp, self.path)
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)

    def delete(self) -> None:
        try:
            self.path.unlink()
        except FileNotFoundError:
            pass


# ---------------------------------------------------------------------------------- manager


@runtime_checkable
class TokenProvider(Protocol):
    """Anything that can hand out access tokens. ``refresh`` is called once after a 401."""

    def get_access_token(self) -> str | Awaitable[str | None] | None: ...


class TokenManager:
    """Keeps an access token fresh. Give it to ``ChatClient(access_token=manager)``.

    It refreshes shortly before expiry, never runs two refreshes at once, persists rotated tokens through
    ``store`` / ``on_tokens`` (Kick may rotate the refresh token) and keeps using a still-valid token if a
    refresh fails.
    """

    def __init__(
        self,
        *,
        access_token: str | None = None,
        refresh_token: str | None = None,
        expires_at: float | None = None,
        client_id: str | None = None,
        client_secret: str | None = None,
        refresh_skew: float = 60.0,
        store: TokenStore | None = None,
        on_tokens: Callable[[OAuthTokens], Awaitable[None] | None] | None = None,
        oauth_base_url: str = KICK_OAUTH_BASE,
        timeout: float | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._access = access_token
        self._refresh = refresh_token
        self._expires_at = expires_at
        self._client_id = client_id
        self._client_secret = client_secret
        self._skew = refresh_skew
        self._store = store
        self._on_tokens = on_tokens
        self._oauth_base = oauth_base_url
        self._timeout = timeout
        self._http = http_client
        self._inflight: asyncio.Task[str | None] | None = None
        if access_token is None and refresh_token is None and store is not None:
            saved = store.load()
            if saved:
                self._access, self._refresh, self._expires_at = (
                    saved.access_token,
                    saved.refresh_token,
                    saved.expires_at,
                )

    @classmethod
    def from_tokens(cls, tokens: OAuthTokens, **options: Any) -> TokenManager:
        """Build a manager from a fresh :func:`exchange_code` result (and save it if a ``store`` is given)."""
        mgr = cls(
            access_token=tokens.access_token,
            refresh_token=tokens.refresh_token,
            expires_at=tokens.expires_at,
            **options,
        )
        if mgr._store is not None:
            mgr._store.save(tokens)
        return mgr

    @property
    def can_refresh(self) -> bool:
        return bool(self._refresh and self._client_id and self._client_secret)

    @property
    def expires_at(self) -> float | None:
        return self._expires_at

    @property
    def _expiring_soon(self) -> bool:
        return self._expires_at is not None and time.time() >= self._expires_at - self._skew

    async def get_access_token(self) -> str | None:
        if self._access and not self._expiring_soon:
            return self._access
        if not self.can_refresh:
            return self._access
        try:
            return await self.refresh()
        except Exception:
            # Still inside its real lifetime? Keep using it rather than failing the call.
            if self._access and self._expires_at is not None and time.time() < self._expires_at:
                return self._access
            raise

    async def refresh(self) -> str | None:
        if not self.can_refresh:
            raise AuthError(
                "Cannot refresh: TokenManager needs refresh_token, client_id and client_secret.", code="NO_REFRESH"
            )
        if self._inflight is None or self._inflight.done():
            self._inflight = asyncio.get_running_loop().create_task(self._do_refresh())
        return await asyncio.shield(self._inflight)

    async def _do_refresh(self) -> str:
        assert self._client_id and self._client_secret and self._refresh
        tokens = await refresh_access_token(
            client_id=self._client_id,
            client_secret=self._client_secret,
            refresh_token=self._refresh,
            oauth_base_url=self._oauth_base,
            timeout=self._timeout,
            client=self._http,
        )
        self._access = tokens.access_token
        self._refresh = tokens.refresh_token or self._refresh
        self._expires_at = tokens.expires_at
        if tokens.refresh_token is None:
            tokens.refresh_token = self._refresh
        for persist in (self._store.save if self._store else None, self._on_tokens):
            if persist is None:
                continue
            try:
                r = persist(tokens)
                if inspect.isawaitable(r):
                    await r
            except Exception:
                pass
        return tokens.access_token


# ---------------------------------------------------------------------------------- interactive login

_PAGE = (
    "<!doctype html><meta charset=utf-8><title>kick-live-chat</title>"
    "<body style='font-family:system-ui;max-width:32rem;margin:4rem auto'><h2>{title}</h2><p>{body}</p>"
)


async def login_interactive(
    *,
    client_id: str,
    client_secret: str,
    scopes: list[str] | None = None,
    redirect_uri: str = "http://localhost:8765/callback",
    open_browser: bool = True,
    timeout: float = 300.0,
    on_url: Callable[[str], None] | None = None,
    oauth_base_url: str = KICK_OAUTH_BASE,
    client: httpx.AsyncClient | None = None,
) -> OAuthTokens:
    """Runs the whole OAuth flow: starts a tiny local server, opens the browser, checks ``state``, exchanges
    the code. The ``redirect_uri`` must be registered in your Kick app. Use port ``0`` to pick a free port
    (then register nothing: only useful with a custom ``oauth_base_url`` in tests)."""
    parts = urlsplit(redirect_uri)
    if parts.scheme != "http" or parts.hostname not in ("localhost", "127.0.0.1", "::1"):
        raise ValidationError(
            "login_interactive needs a local http redirect_uri such as http://localhost:8765/callback."
        )
    cb_path = parts.path or "/"
    pkce, state = generate_pkce(), generate_state()
    result: asyncio.Future[tuple[str | None, str | None]] = asyncio.get_running_loop().create_future()

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            line = (await asyncio.wait_for(reader.readline(), 10)).decode("latin-1")
            target = line.split(" ")[1] if line.count(" ") >= 2 else "/"
            while (await asyncio.wait_for(reader.readline(), 10)) not in (b"\r\n", b"\n", b""):
                pass
            u = urlsplit(target)
            q = parse_qs(u.query)
            if u.path != cb_path or not ({"code", "error"} & q.keys()):
                status, body = "404 Not Found", _PAGE.format(title="Not found", body="Wrong path.")
            else:
                err = (q.get("error") or [""])[0] or None
                got_state = (q.get("state") or [""])[0]
                if err:
                    status, body = "400 Bad Request", _PAGE.format(title="Login failed", body=f"Kick said: {err}")
                    if not result.done():
                        result.set_result(
                            (None, f"Kick returned an error: {err} {(q.get('error_description') or [''])[0]}".strip())
                        )
                elif not secrets.compare_digest(got_state, state):
                    status, body = "400 Bad Request", _PAGE.format(title="Login failed", body="State mismatch.")
                    if not result.done():
                        result.set_result((None, "State mismatch: the callback did not come from this login attempt."))
                else:
                    status, body = (
                        "200 OK",
                        _PAGE.format(title="Logged in", body="You can close this tab and go back to your terminal."),
                    )
                    if not result.done():
                        result.set_result(((q.get("code") or [""])[0], None))
            data = body.encode()
            writer.write(
                f"HTTP/1.1 {status}\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {len(data)}\r\nConnection: close\r\n\r\n".encode()
                + data
            )
            await writer.drain()
        except (asyncio.TimeoutError, ConnectionError, IndexError):
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(
        handle,
        parts.hostname if parts.hostname != "localhost" else "127.0.0.1",
        parts.port if parts.port is not None else 80,
    )
    try:
        port = server.sockets[0].getsockname()[1]
        actual_redirect = f"http://{parts.hostname}:{port}{cb_path}"
        url = build_authorize_url(
            client_id=client_id,
            redirect_uri=actual_redirect,
            scopes=scopes or MODERATOR_SCOPES,
            state=state,
            code_challenge=pkce.challenge,
            oauth_base_url=oauth_base_url,
        )
        if on_url:
            on_url(url)
        if open_browser:
            try:
                webbrowser.open(url)
            except Exception:
                pass
        try:
            code, error = await asyncio.wait_for(result, timeout)
        except asyncio.TimeoutError as exc:
            raise AuthError(f"No login callback after {timeout:g} s.", code="LOGIN_TIMEOUT", cause=exc) from exc
        if error or not code:
            raise AuthError(error or "Kick sent no authorization code.", code="LOGIN_FAILED")
        return await exchange_code(
            client_id=client_id,
            client_secret=client_secret,
            redirect_uri=actual_redirect,
            code=code,
            code_verifier=pkce.verifier,
            oauth_base_url=oauth_base_url,
            client=client,
        )
    finally:
        server.close()
        await server.wait_closed()
