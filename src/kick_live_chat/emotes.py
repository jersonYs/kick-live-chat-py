"""Emote helpers: Kick emotes (already in the message) plus optional 7TV channel/global emotes, with
tokenizing and HTML rendering for overlays and web chat readers."""

from __future__ import annotations

import html
import re
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

import httpx

from .errors import KickChatError, RequestTimeoutError
from .message import EMOTE_RE, ChatMessage, emote_url
from .util import as_dict

SEVENTV_API = "https://7tv.io/v3"
_ZERO_WIDTH_FLAG = 1 << 8


@dataclass(frozen=True, slots=True)
class EmoteInfo:
    name: str
    url: str
    provider: str = "kick"
    id: str = ""
    animated: bool = False
    #: 7TV "zero width" emotes are drawn on top of the previous emote.
    zero_width: bool = False


@dataclass(frozen=True, slots=True)
class Segment:
    kind: str  # "text" or "emote"
    text: str
    emote: EmoteInfo | None = None


class SevenTV:
    """Minimal 7TV v3 client (public API, no key needed)."""

    def __init__(
        self,
        *,
        base_url: str = SEVENTV_API,
        timeout: float = 10.0,
        client: httpx.AsyncClient | None = None,
        size: str = "2x",
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self._client = client
        self.size = size

    async def _get(self, path: str) -> Any:
        http = self._client or httpx.AsyncClient()
        try:
            res = await http.get(f"{self.base_url}{path}", timeout=self.timeout)
        except httpx.TimeoutException as e:
            raise RequestTimeoutError("7TV did not answer in time.", cause=e) from e
        except httpx.HTTPError as e:
            raise KickChatError(f"Could not reach 7TV: {e}", cause=e, code="SEVENTV") from e
        finally:
            if self._client is None:
                await http.aclose()
        if res.status_code == 404:
            return None
        if not res.is_success:
            raise KickChatError(f"7TV answered HTTP {res.status_code}.", code="SEVENTV")
        return res.json()

    def _parse(self, emotes: Any) -> dict[str, EmoteInfo]:
        out: dict[str, EmoteInfo] = {}
        for e in emotes if isinstance(emotes, list) else []:
            if not isinstance(e, dict) or not e.get("name") or not e.get("id"):
                continue
            data = as_dict(e.get("data"))
            host = as_dict(data.get("host"))
            base = host.get("url") or f"//cdn.7tv.app/emote/{e['id']}"
            url = f"https:{base}/{self.size}.webp" if base.startswith("//") else f"{base}/{self.size}.webp"
            out[e["name"]] = EmoteInfo(
                name=e["name"], url=url, provider="7tv", id=str(e["id"]), animated=data.get("animated") is True,
                zero_width=bool((e.get("flags") or 0) & _ZERO_WIDTH_FLAG),
            )  # fmt: skip
        return out

    async def global_emotes(self) -> dict[str, EmoteInfo]:
        data = await self._get("/emote-sets/global")
        return self._parse(data.get("emotes") if isinstance(data, dict) else None)

    async def channel_emotes(self, kick_user_id: int) -> dict[str, EmoteInfo]:
        """Emotes of a Kick channel's active 7TV set. Empty if the streamer has no 7TV account."""
        data = await self._get(f"/users/kick/{kick_user_id}")
        es = data.get("emote_set") if isinstance(data, dict) else None
        return self._parse(es.get("emotes") if isinstance(es, dict) else None)


class EmoteResolver:
    """Turns messages into segments / HTML with Kick and 7TV emotes resolved.

    .. code-block:: python

        emotes = EmoteResolver()
        await emotes.load_7tv(kick_user_id=123)
        html_line = emotes.render_html(message)
    """

    def __init__(self, seventv: SevenTV | None = None) -> None:
        self.seventv = seventv or SevenTV()
        self._third_party: dict[str, EmoteInfo] = {}

    async def load_7tv(self, kick_user_id: int | None = None, *, include_global: bool = True) -> int:
        """Loads global and/or channel 7TV emotes; returns how many are known now. Failures are swallowed
        (emotes are decoration; chat must keep working)."""
        fetchers: list[Callable[[], Awaitable[dict[str, EmoteInfo]]]] = []
        if include_global:
            fetchers.append(self.seventv.global_emotes)
        if kick_user_id is not None:
            uid = kick_user_id
            fetchers.append(lambda: self.seventv.channel_emotes(uid))
        for fetch in fetchers:
            try:
                self._third_party.update(await fetch())
            except KickChatError:
                continue
        return len(self._third_party)

    def add_emotes(self, emotes: dict[str, EmoteInfo]) -> None:
        self._third_party.update(emotes)

    def tokenize(self, message: ChatMessage | str) -> list[Segment]:
        content = message if isinstance(message, str) else message.content
        segments: list[Segment] = []
        pos = 0

        def add_text(t: str) -> None:
            for part in re.split(r"(\s+)", t):
                if not part:
                    continue
                info = self._third_party.get(part)
                if info:
                    segments.append(Segment("emote", part, info))
                elif segments and segments[-1].kind == "text":
                    segments[-1] = Segment("text", segments[-1].text + part)
                else:
                    segments.append(Segment("text", part))

        for m in EMOTE_RE.finditer(content):
            add_text(content[pos : m.start()])
            segments.append(
                Segment(
                    "emote",
                    m.group(2),
                    EmoteInfo(name=m.group(2), url=emote_url(m.group(1)), provider="kick", id=m.group(1)),
                )
            )
            pos = m.end()
        add_text(content[pos:])
        return segments

    def render_html(self, message: ChatMessage | str, *, height: int = 28, css_class: str = "emote") -> str:
        """Escaped HTML with ``<img>`` tags for emotes. Safe to drop into a page (all text is escaped)."""
        out: list[str] = []
        for seg in self.tokenize(message):
            if seg.kind == "text":
                out.append(html.escape(seg.text))
            else:
                assert seg.emote is not None
                out.append(
                    f'<img class="{css_class}" src="{html.escape(seg.emote.url, quote=True)}" alt="{html.escape(seg.text, quote=True)}" title="{html.escape(seg.text, quote=True)}" style="height:{int(height)}px;vertical-align:middle">'
                )
        return "".join(out)
