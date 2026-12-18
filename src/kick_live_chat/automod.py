"""AutoMod: rules + escalating punishments. Plug it into a :class:`~kick_live_chat.ChatClient` and it moderates
every message: first offence deletes, repeat offences time out longer, persistent ones ban.

.. code-block:: python

    automod = AutoMod(client, rules=[rules.links(allow=["kick.com"]), rules.caps(), rules.blocked_words(["scam"])])
    automod.attach()
"""

from __future__ import annotations

import inspect
import logging
import re
import time
import unicodedata
from collections import deque
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Protocol, Union, runtime_checkable
from urllib.parse import urlsplit

from .events import EventEmitter
from .message import ChatMessage
from .util import grapheme_length, parse_duration

if TYPE_CHECKING:
    from .client import ChatClient

_log = logging.getLogger("kick_live_chat.automod")


# ---------------------------------------------------------------------------------- actions


@dataclass(frozen=True, slots=True)
class Delete:
    """Delete the offending message only."""


@dataclass(frozen=True, slots=True)
class Timeout:
    duration: int | str = "1m"
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class Ban:
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class Warn:
    """Reply in chat. ``{user}`` and ``{reason}`` are filled in."""

    text: str = "@{user}, please follow the chat rules ({reason})."


Action = Union[Delete, Timeout, Ban, Warn]  # noqa: UP007

DEFAULT_ESCALATION: tuple[Action, ...] = (
    Delete(),
    Timeout("1m"),
    Timeout("10m"),
    Timeout("1h"),
    Ban("Repeated automod violations"),
)


# ---------------------------------------------------------------------------------- rule plumbing


@dataclass(slots=True)
class Violation:
    rule: str
    reason: str
    #: Skip escalation and apply exactly this (e.g. a scam link deserves an immediate ban).
    actions: tuple[Action, ...] | None = None


@dataclass(slots=True)
class RuleContext:
    message: ChatMessage
    #: Lowercased, accent-stripped, leetspeak-folded text.
    normalized: str
    #: The same user's previous messages in this channel inside ``history_window`` (oldest first): (time, normalized text).
    history: list[tuple[float, str]]
    now: float


RuleResult = Union[None, str, Violation]  # noqa: UP007


@runtime_checkable
class Rule(Protocol):
    name: str

    def check(self, ctx: RuleContext) -> RuleResult | Awaitable[RuleResult]: ...


class FunctionRule:
    def __init__(self, name: str, fn: Callable[[RuleContext], RuleResult | Awaitable[RuleResult]]) -> None:
        self.name = name
        self._fn = fn

    def check(self, ctx: RuleContext) -> RuleResult | Awaitable[RuleResult]:
        return self._fn(ctx)


def rule(name: str) -> Callable[[Callable[[RuleContext], RuleResult]], FunctionRule]:
    """Decorator for custom rules: return a reason string (or a :class:`Violation`) to flag, ``None`` to pass."""

    def deco(fn: Callable[[RuleContext], RuleResult]) -> FunctionRule:
        return FunctionRule(name, fn)

    return deco


_LEET = str.maketrans(
    {"0": "o", "1": "i", "3": "e", "4": "a", "5": "s", "7": "t", "@": "a", "$": "s", "!": "i", "|": "i"}
)
_ZERO_WIDTH = dict.fromkeys(map(ord, "\u200b\u200c\u200d\u2060\ufeff\u00ad"))


def normalize_text(text: str) -> str:
    """Lowercase, strip accents / zero-width chars, fold leetspeak, collapse whitespace."""
    t = unicodedata.normalize("NFKD", text).translate(_ZERO_WIDTH)
    t = "".join(c for c in t if not unicodedata.combining(c)).lower().translate(_LEET)
    return re.sub(r"\s+", " ", t).strip()


# ---------------------------------------------------------------------------------- the engine


class AutoMod(EventEmitter):
    """Runs rules on every message and applies an escalation ladder per (channel, user).

    Events: ``violation(message, violation, actions)``, ``action(action, message, result)``, ``error``.
    """

    def __init__(
        self,
        client: ChatClient,
        *,
        rules: Iterable[Rule] = (),
        escalation: Iterable[Action] = DEFAULT_ESCALATION,
        strike_decay: float = 600.0,
        exempt_roles: Iterable[str] = ("broadcaster", "moderator"),
        exempt_users: Iterable[str | int] = (),
        channels: Iterable[str] | None = None,
        delete_message: bool = True,
        history_window: float = 60.0,
        dry_run: bool = False,
    ) -> None:
        super().__init__()
        from .constants import normalize_slug

        self._norm_slug = normalize_slug
        self.client = client
        self.rules: list[Rule] = list(rules)
        self.escalation: list[Action] = list(escalation) or [Delete()]
        self.strike_decay = strike_decay
        self.exempt_roles = set(exempt_roles)
        self.exempt_users: set[str | int] = {normalize_slug(u) if isinstance(u, str) else u for u in exempt_users}
        self.channels = {normalize_slug(c) for c in channels} if channels is not None else None
        self.delete_message = delete_message
        self.history_window = history_window
        self.dry_run = dry_run
        self._strikes: dict[tuple[str, int], list[float]] = {}
        self._history: dict[tuple[str, int], deque[tuple[float, str]]] = {}
        self._attached = False

    # ------------------------------------------------------------------ wiring

    def attach(self) -> AutoMod:
        """Starts moderating every message the client receives."""
        if not self._attached:
            self.client.on("message", self.handle)
            self._attached = True
        return self

    def detach(self) -> None:
        if self._attached:
            self.client.off("message", self.handle)
            self._attached = False

    def add_rule(self, r: Rule) -> AutoMod:
        self.rules.append(r)
        return self

    def remove_rule(self, name: str) -> bool:
        before = len(self.rules)
        self.rules = [r for r in self.rules if r.name != name]
        return len(self.rules) != before

    def strikes(self, channel: str, user_id: int) -> int:
        self._decay((self._norm_slug(channel), user_id))
        return len(self._strikes.get((self._norm_slug(channel), user_id), ()))

    def forgive(self, channel: str, user_id: int) -> None:
        """Clears a user's strikes."""
        self._strikes.pop((self._norm_slug(channel), user_id), None)

    # ------------------------------------------------------------------ core

    def is_exempt(self, m: ChatMessage) -> bool:
        if m.sender.id in self.exempt_users or self._norm_slug(m.sender.username) in self.exempt_users:
            return True
        return any(m.has_badge(role) for role in self.exempt_roles)

    def _decay(self, key: tuple[str, int]) -> None:
        lst = self._strikes.get(key)
        if lst is None:
            return
        cutoff = time.monotonic() - self.strike_decay
        lst[:] = [t for t in lst if t >= cutoff]
        if not lst:
            del self._strikes[key]

    async def evaluate(self, m: ChatMessage) -> Violation | None:
        """Runs the rules and returns the first violation, without punishing. Handy for tests and dry runs."""
        now = time.monotonic()
        key = (m.channel, m.sender.id)
        norm = normalize_text(m.text)
        hist = self._history.setdefault(key, deque(maxlen=50))
        while hist and hist[0][0] < now - self.history_window:
            hist.popleft()
        ctx = RuleContext(message=m, normalized=norm, history=list(hist), now=now)
        hist.append((now, norm))
        for r in list(self.rules):
            try:
                res = r.check(ctx)
                if inspect.isawaitable(res):
                    res = await res
            except Exception as e:
                self.emit("error", e)
                continue
            if res:
                return res if isinstance(res, Violation) else Violation(rule=r.name, reason=str(res))
        return None

    async def handle(self, m: ChatMessage) -> Violation | None:
        if m.type != "message" and m.type != "reply":
            return None
        if self.channels is not None and m.channel not in self.channels:
            return None
        if self.is_exempt(m):
            return None
        v = await self.evaluate(m)
        if v is None:
            return None
        key = (m.channel, m.sender.id)
        if v.actions is not None:
            actions: tuple[Action, ...] = v.actions
        else:
            self._decay(key)
            lst = self._strikes.setdefault(key, [])
            lst.append(time.monotonic())
            step = self.escalation[min(len(lst) - 1, len(self.escalation) - 1)]
            actions = (step,)
        if self.delete_message and not any(isinstance(a, Delete) for a in actions):
            actions = (Delete(), *actions)
        self.emit("violation", m, v, actions)
        if not self.dry_run:
            for a in actions:
                try:
                    result = await self._apply(a, m, v)
                except Exception as e:
                    self.emit("error", e)
                    continue
                self.emit("action", a, m, result)
        return v

    async def _apply(self, a: Action, m: ChatMessage, v: Violation) -> Any:
        c = self.client
        if isinstance(a, Delete):
            return await c.delete_message(m)
        if isinstance(a, Timeout):
            return await c.timeout(m.channel, m, parse_duration(a.duration), reason=a.reason or v.reason)
        if isinstance(a, Ban):
            return await c.ban(m.channel, m, reason=a.reason or v.reason)
        if isinstance(a, Warn):
            return await c.say(m.channel, a.text.format(user=m.sender.username, reason=v.reason))
        raise TypeError(f"Unknown automod action: {a!r}")


# ---------------------------------------------------------------------------------- built-in rules


class _Rules:
    """Namespace of ready-made rules: ``from kick_live_chat.automod import rules``."""

    # URL detection -----------------------------------------------------------------
    _URL_RE = re.compile(r"(?:https?://|www\.)[^\s<>\"']+", re.IGNORECASE)
    _TLDS = "com|net|org|io|gg|tv|me|co|xyz|info|biz|ru|cn|tk|ml|ga|cf|gq|top|site|online|shop|live|link|click|ly|to|cc|us|uk|de|fr|es|ec"
    _BARE_RE = re.compile(rf"(?<![\w@.-])((?:[a-z0-9-]+\.)+(?:{_TLDS}))(?![\w-])", re.IGNORECASE)

    @classmethod
    def extract_hosts(cls, text: str) -> list[str]:
        hosts: list[str] = []
        for raw in cls._URL_RE.findall(text):
            u = raw if raw.lower().startswith("http") else f"http://{raw}"
            h = urlsplit(u).hostname
            if h:
                hosts.append(h.lower())
        scrubbed = cls._URL_RE.sub(" ", text)
        hosts += [m.group(1).lower() for m in cls._BARE_RE.finditer(scrubbed)]
        return hosts

    def links(
        self,
        *,
        allow: Iterable[str] = (),
        allow_roles: Iterable[str] = ("subscriber", "vip", "founder", "og"),
        actions: Iterable[Action] | None = None,
    ) -> Rule:
        allowed = {a.lower().lstrip(".") for a in allow}
        roles = set(allow_roles)

        def check(ctx: RuleContext) -> RuleResult:
            if any(ctx.message.has_badge(r) for r in roles):
                return None
            for h in self.extract_hosts(ctx.message.text):
                if not any(h == a or h.endswith("." + a) for a in allowed):
                    return Violation("links", f"links are not allowed ({h})", tuple(actions) if actions else None)
            return None

        return FunctionRule("links", check)

    def caps(self, *, min_length: int = 10, max_ratio: float = 0.7) -> Rule:
        def check(ctx: RuleContext) -> RuleResult:
            letters = [c for c in ctx.message.text_without_emotes if c.lower() != c.upper()]
            if len(letters) < min_length:
                return None
            ratio = sum(c.isupper() for c in letters) / len(letters)
            return f"too many capital letters ({ratio:.0%})" if ratio > max_ratio else None

        return FunctionRule("caps", check)

    def char_spam(self, *, max_run: int = 12) -> Rule:
        pat = re.compile(rf"(.)\1{{{max_run},}}", re.DOTALL)

        def check(ctx: RuleContext) -> RuleResult:
            return "repeated characters" if pat.search(ctx.message.text) else None

        return FunctionRule("char_spam", check)

    def emote_spam(self, *, max_emotes: int = 10) -> Rule:
        def check(ctx: RuleContext) -> RuleResult:
            n = len(ctx.message.emotes)
            return f"too many emotes ({n})" if n > max_emotes else None

        return FunctionRule("emote_spam", check)

    def mentions(self, *, max_mentions: int = 5) -> Rule:
        def check(ctx: RuleContext) -> RuleResult:
            n = len(ctx.message.mentions)
            return f"too many mentions ({n})" if n > max_mentions else None

        return FunctionRule("mentions", check)

    def max_length(self, *, max_chars: int = 300) -> Rule:
        def check(ctx: RuleContext) -> RuleResult:
            return (
                f"message too long (> {max_chars} characters)"
                if grapheme_length(ctx.message.text) > max_chars
                else None
            )

        return FunctionRule("max_length", check)

    def repetition(self, *, max_repeats: int = 3, min_length: int = 4) -> Rule:
        """The same text again and again inside the history window."""

        def check(ctx: RuleContext) -> RuleResult:
            if len(ctx.normalized) < min_length:
                return None
            same = sum(1 for _t, txt in ctx.history if txt == ctx.normalized)
            return "repeating the same message" if same >= max_repeats else None

        return FunctionRule("repetition", check)

    def flood(self, *, max_messages: int = 6, per_seconds: float = 5.0) -> Rule:
        def check(ctx: RuleContext) -> RuleResult:
            recent = sum(1 for t, _ in ctx.history if t >= ctx.now - per_seconds)
            return "sending messages too fast" if recent >= max_messages else None

        return FunctionRule("flood", check)

    def symbols(self, *, min_length: int = 10, max_ratio: float = 0.6) -> Rule:
        def check(ctx: RuleContext) -> RuleResult:
            t = ctx.message.text_without_emotes.replace(" ", "")
            if len(t) < min_length:
                return None
            sym = sum(1 for c in t if not c.isalnum())
            return "too many symbols" if sym / len(t) > max_ratio else None

        return FunctionRule("symbols", check)

    _EMAIL = re.compile(r"[\w.+-]+@[\w-]+\.[\w.-]+")
    _PHONE = re.compile(r"(?<!\d)(?:\+?\d[\s().-]?){9,14}\d(?!\d)")

    def personal_info(self) -> Rule:
        """Emails and phone numbers."""

        def check(ctx: RuleContext) -> RuleResult:
            t = ctx.message.text
            if self._EMAIL.search(t) or self._PHONE.search(t):
                return "do not share personal information"
            return None

        return FunctionRule("personal_info", check)

    def blocked_words(
        self,
        words: Iterable[str | re.Pattern[str]] = (),
        *,
        whole_word: bool = True,
        actions: Iterable[Action] | None = None,
    ) -> Rule:
        """Strings are matched on normalized text (so ``Sc4m`` and ``sçam`` both hit ``scam``); compiled regexes
        are searched on the raw text."""
        plain: list[re.Pattern[str]] = []
        raw_patterns: list[re.Pattern[str]] = []
        for w in words:
            if isinstance(w, re.Pattern):
                raw_patterns.append(w)
            else:
                nw = re.escape(normalize_text(w))
                plain.append(re.compile(rf"(?<![^\W_]){nw}(?![^\W_])" if whole_word else nw))
        forced = tuple(actions) if actions else None

        def check(ctx: RuleContext) -> RuleResult:
            if any(p.search(ctx.normalized) for p in plain) or any(p.search(ctx.message.text) for p in raw_patterns):
                return Violation("blocked_words", "blocked word", forced)
            return None

        return FunctionRule("blocked_words", check)


rules = _Rules()
