"""One HTTP request with timeout, bounded retries and typed errors (httpx under the hood).

It never raises a raw ``httpx`` / ``json`` error: callers only see :class:`~kick_live_chat.errors.KickChatError`
subclasses.
"""

from __future__ import annotations

import asyncio
import email.utils
import json
import time
from dataclasses import dataclass
from typing import Any

import httpx

from .constants import DEFAULT_HTTP_TIMEOUT
from .errors import (
    AuthError,
    KickApiError,
    KickConnectionError,
    KickPermissionError,
    NotFoundError,
    RateLimitError,
    RequestTimeoutError,
)
from .util import backoff_delay

MAX_RETRY_AFTER = 30.0


@dataclass(slots=True)
class HttpResult:
    status: int
    #: ``json["data"]`` when present, else the whole JSON body. ``None`` for empty bodies.
    data: Any
    json: Any
    text: str


def parse_retry_after(header: str | None) -> float | None:
    if not header:
        return None
    try:
        return max(0.0, float(header))
    except ValueError:
        pass
    try:
        dt = email.utils.parsedate_to_datetime(header)
    except (TypeError, ValueError):
        return None
    return max(0.0, dt.timestamp() - time.time())


def _safe_json(text: str) -> Any:
    if not text:
        return None
    try:
        return json.loads(text)
    except ValueError:
        return None


def _message_of(j: Any, fallback: str = "") -> str:
    if isinstance(j, dict):
        for key in ("message", "error_description", "error"):
            v = j.get(key)
            if isinstance(v, str) and v:
                return v
    return fallback


def map_error(
    status: int, text: str, j: Any, retry_after: float | None, *, what: str, method: str, scope: str | None
) -> KickApiError | AuthError:
    detail = _message_of(j)
    suffix = f": {detail}" if detail else ""
    if status == 401:
        return AuthError(
            f"Kick rejected the token (HTTP 401) while trying to {what}{suffix}. It may be expired or revoked.",
            status=status,
            code="UNAUTHORIZED",
        )
    if status == 403:
        hint = (
            f' The token probably lacks the "{scope}" scope, or the account is not allowed to do this in that channel'
            " (it must be the broadcaster or a moderator)."
            if scope
            else " The token probably lacks the required scope or permission."
        )
        return KickPermissionError(f"Kick refused to {what} (HTTP 403).{hint}{suffix}", status, text, scope)
    if status == 404:
        return NotFoundError(f"Not found while trying to {what} (HTTP 404){suffix}.", status, text)
    if status == 429:
        return RateLimitError(
            f"Rate limited by Kick while trying to {what} (HTTP 429){suffix}.", status, text, retry_after
        )
    return KickApiError(f"Kick could not {what} (HTTP {status}){suffix}.", status, text)


async def kick_request(
    method: str,
    url: str,
    *,
    query: dict[str, Any] | None = None,
    token: str | None = None,
    json_body: Any = None,
    form: dict[str, str | None] | None = None,
    headers: dict[str, str] | None = None,
    timeout: float = DEFAULT_HTTP_TIMEOUT,
    retries: int = 2,
    idempotent: bool = False,
    client: httpx.AsyncClient | None = None,
    what: str | None = None,
    scope: str | None = None,
) -> HttpResult:
    """Runs one request. 429 is always retried (the request was not processed); network errors and
    502-504 only when ``idempotent`` is true."""
    what = what or f"{method} request"
    hdrs = {"Accept": "application/json", **(headers or {})}
    if token:
        hdrs["Authorization"] = f"Bearer {token}"
    kwargs: dict[str, Any] = {}
    if query:
        kwargs["params"] = {k: v for k, v in query.items() if v is not None}
    if form is not None:
        kwargs["data"] = {k: v for k, v in form.items() if v is not None}
    elif json_body is not None:
        kwargs["json"] = json_body

    own = client is None
    http = client or httpx.AsyncClient()
    try:
        attempt = 0
        while True:
            status, text, retry_after = 0, "", None
            failure: Exception | None = None
            try:
                res = await http.request(method, url, headers=hdrs, timeout=timeout, **kwargs)
                status, text = res.status_code, res.text
                retry_after = parse_retry_after(res.headers.get("retry-after"))
            except httpx.TimeoutException as exc:
                failure = RequestTimeoutError(f"Timed out after {timeout:g} s while trying to {what}.", cause=exc)
            except httpx.HTTPError as exc:
                failure = KickConnectionError(f"Network error while trying to {what}: {exc}", cause=exc)

            if failure is not None:
                if idempotent and attempt < retries:
                    await asyncio.sleep(backoff_delay(attempt, 0.4, 8.0))
                    attempt += 1
                    continue
                raise failure

            if 200 <= status < 300:
                j = _safe_json(text)
                data = j["data"] if isinstance(j, dict) and "data" in j else j
                return HttpResult(status=status, data=data, json=j, text=text)

            j = _safe_json(text)
            retryable = status == 429 or (idempotent and status in (502, 503, 504))
            if retryable and attempt < retries:
                wait = retry_after if retry_after is not None else backoff_delay(attempt, 0.5, 8.0)
                if wait <= MAX_RETRY_AFTER:
                    await asyncio.sleep(wait)
                    attempt += 1
                    continue
            raise map_error(status, text, j, retry_after, what=what, method=method, scope=scope)
    finally:
        if own:
            await http.aclose()
