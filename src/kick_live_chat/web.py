"""Fetcher for Kick's *unofficial* web API, built to survive Cloudflare.

Order of attempts: ``httpx`` -> ``curl_cffi`` (browser TLS impersonation, if installed) -> the ``curl`` binary.
A later transport is only tried when the earlier one looked *blocked* (403/429, an HTML challenge page,
network error), never on a clean 404.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import httpx

from .constants import BROWSER_UA, DEFAULT_HTTP_TIMEOUT, KICK_WEB_API
from .errors import BlockedError, ChannelNotFoundError, ResolveError


class WebFetcher:
    def __init__(
        self,
        *,
        base_url: str = KICK_WEB_API,
        curl_fallback: bool = True,
        impersonate: bool = True,
        timeout: float = DEFAULT_HTTP_TIMEOUT,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.curl_fallback = curl_fallback
        self.impersonate = impersonate
        self.timeout = timeout
        self._client = client

    def url(self, path: str) -> str:
        return path if path.startswith("http") else f"{self.base_url}/{path.lstrip('/')}"

    async def get_json(self, path: str, *, what: str = "the request") -> Any:
        url = self.url(path)
        try:
            return await self._via_httpx(url, what)
        except BlockedError as first:
            err: Exception = first
        if self.impersonate:
            try:
                return await self._via_curl_cffi(url, what)
            except ImportError:
                pass
            except BlockedError as e:
                err = e
        if self.curl_fallback:
            return await self._via_curl(url, what)
        raise err

    # ------------------------------------------------------------------ transports

    @staticmethod
    def _parse(what: str, text: str) -> Any:
        try:
            return json.loads(text)
        except ValueError as exc:
            # Cloudflare challenge pages are HTML with a 200: treat them as a block, not a parse bug.
            if text.lstrip().startswith("<"):
                raise BlockedError(
                    f"Kick answered with an HTML page for {what} (probably a Cloudflare challenge).", cause=exc
                ) from exc
            raise ResolveError(f"Could not parse Kick's response for {what}.", cause=exc) from exc

    @staticmethod
    def _check_status(status: int, what: str, source: str) -> None:
        if status == 404:
            raise ChannelNotFoundError(f"Not found on Kick: {what}.")
        if status in (403, 429):
            raise BlockedError(f"Kick refused {what} (HTTP {status}, probably Cloudflare) [{source}].")
        if not 200 <= status < 300:
            raise ResolveError(f"Lookup for {what} failed with HTTP {status}.")

    async def _via_httpx(self, url: str, what: str) -> Any:
        client = self._client or httpx.AsyncClient()
        try:
            res = await client.get(
                url,
                headers={"Accept": "application/json", "User-Agent": BROWSER_UA},
                timeout=self.timeout,
                follow_redirects=True,
            )
        except httpx.HTTPError as exc:
            raise BlockedError(f"Network error during {what}: {exc}", cause=exc, code="NETWORK") from exc
        finally:
            if self._client is None:
                await client.aclose()
        self._check_status(res.status_code, what, "httpx")
        return self._parse(what, res.text)

    async def _via_curl_cffi(self, url: str, what: str) -> Any:
        from curl_cffi.requests import AsyncSession  # optional dependency

        try:
            async with AsyncSession(impersonate="chrome") as s:
                res = await s.get(url, headers={"Accept": "application/json"}, timeout=self.timeout)
        except Exception as exc:
            raise BlockedError(f"curl_cffi failed during {what}: {exc}", cause=exc) from exc
        self._check_status(res.status_code, what, "curl_cffi")
        return self._parse(what, res.text)

    async def _via_curl(self, url: str, what: str) -> Any:
        try:
            proc = await asyncio.create_subprocess_exec(
                "curl", "-sS", "-L", "--max-time", str(int(self.timeout + 0.999)),
                "-H", "Accept: application/json", "-A", BROWSER_UA, "-w", "\n%{http_code}", url,
                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            )  # fmt: skip
            out, _err = await asyncio.wait_for(proc.communicate(), timeout=self.timeout + 5)
        except (OSError, asyncio.TimeoutError) as exc:
            raise BlockedError(f"curl fallback failed for {what} (is curl installed?).", cause=exc) from exc
        stdout = out.decode("utf-8", "replace")
        nl = stdout.rfind("\n")
        try:
            status = int(stdout[nl + 1 :])
        except ValueError:
            raise BlockedError(f"curl fallback gave no HTTP status for {what}.") from None
        if status == 404:
            raise ChannelNotFoundError(f"Not found on Kick: {what}.")
        if status != 200:
            raise BlockedError(f"curl fallback got HTTP {status} for {what}.")
        return self._parse(what, stdout[:nl])
