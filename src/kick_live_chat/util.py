"""Small helpers: grapheme-aware text splitting, duration parsing, bounded maps, backoff, JSON-ification."""

from __future__ import annotations

import dataclasses
import enum
import math
import random
import re
import unicodedata
from collections import OrderedDict
from collections.abc import Iterator
from datetime import date, datetime
from typing import Any, Generic, TypeVar

from .constants import MAX_MESSAGE_BYTES, MAX_MESSAGE_GRAPHEMES, MAX_TIMEOUT_MINUTES
from .errors import ValidationError

K = TypeVar("K")
V = TypeVar("V")

_ZWJ = "\u200d"


def _is_extend(ch: str) -> bool:
    cp = ord(ch)
    if ch == _ZWJ or cp == 0x20E3:
        return True
    if 0xFE00 <= cp <= 0xFE0F or 0x1F3FB <= cp <= 0x1F3FF or 0xE0020 <= cp <= 0xE007F:
        return True
    return unicodedata.category(ch) in ("Mn", "Me", "Mc")


def _is_regional_indicator(ch: str) -> bool:
    return 0x1F1E6 <= ord(ch) <= 0x1F1FF


def _is_pictographic(ch: str) -> bool:
    cp = ord(ch)
    return cp >= 0x1F000 or 0x2190 <= cp <= 0x2BFF or unicodedata.category(ch) == "So"


def graphemes(text: str) -> list[str]:
    """Splits text into user-perceived characters (emoji sequences and combining marks count once).

    This is a compact approximation of UAX #29 that covers what chat messages contain: combining marks,
    variation selectors, skin tones, ZWJ sequences, flags and keycaps.
    """
    out: list[str] = []
    i, n = 0, len(text)
    while i < n:
        start = i
        ch = text[i]
        i += 1
        if (ch == "\r" and i < n and text[i] == "\n") or (
            _is_regional_indicator(ch) and i < n and _is_regional_indicator(text[i])
        ):
            i += 1
        while i < n:
            c = text[i]
            if _is_extend(c):
                i += 1
                if c == _ZWJ and i < n and _is_pictographic(text[i]):
                    i += 1
                continue
            break
        out.append(text[start:i])
    return out


def grapheme_length(text: str) -> int:
    return len(graphemes(text))


def truncate_graphemes(text: str, max_graphemes: int) -> str:
    g = graphemes(text)
    return text if len(g) <= max_graphemes else "".join(g[:max_graphemes])


def utf8_len(text: str) -> int:
    return len(text.encode("utf-8"))


def fits_in_one_message(
    text: str, max_graphemes: int = MAX_MESSAGE_GRAPHEMES, max_bytes: int = MAX_MESSAGE_BYTES
) -> bool:
    return grapheme_length(text) <= max_graphemes and utf8_len(text) <= max_bytes


def split_message(
    text: str, max_graphemes: int = MAX_MESSAGE_GRAPHEMES, max_bytes: int = MAX_MESSAGE_BYTES
) -> list[str]:
    """Splits a long text into chunks that each fit Kick's limits, preferring to break on whitespace."""
    out: list[str] = []
    chunk: list[str] = []
    size = 0

    def flush(up_to: int) -> None:
        nonlocal chunk, size
        piece = "".join(chunk[:up_to]).strip()
        if piece:
            out.append(piece)
        chunk = chunk[up_to:]
        size = utf8_len("".join(chunk))

    for g in graphemes(text.strip()):
        b = utf8_len(g)
        if len(chunk) + 1 > max_graphemes or size + b > max_bytes:
            cut = len(chunk)
            i = len(chunk) - 1
            while i > len(chunk) / 2:
                if chunk[i].isspace():
                    cut = i + 1
                    break
                i -= 1
            flush(cut)
        chunk.append(g)
        size += b
    flush(len(chunk))
    return out


_DURATION_RE = re.compile(
    r"^\s*(\d+(?:\.\d+)?)\s*(s|sec|secs|m|min|mins|h|hr|hrs|d|day|days|w|wk|week|weeks)?\s*$", re.IGNORECASE
)


def parse_duration(value: int | float | str) -> int:
    """Turns ``10``, ``"30s"``, ``"10m"``, ``"2h"``, ``"1d"``, ``"1w"`` into whole minutes (1 to 10080).

    Plain numbers are minutes; seconds round up.
    """
    if isinstance(value, bool):
        raise ValidationError("Duration must be a number or a string like '10m'.")
    if isinstance(value, (int, float)):
        minutes = float(value)
    else:
        m = _DURATION_RE.match(str(value))
        if not m:
            raise ValidationError(f'Invalid duration "{value}". Use e.g. 10, "30s", "10m", "2h", "1d".')
        n = float(m.group(1))
        unit = (m.group(2) or "m").lower()
        if unit.startswith("s"):
            minutes = n / 60
        elif unit.startswith("h"):
            minutes = n * 60
        elif unit.startswith("d"):
            minutes = n * 1440
        elif unit.startswith("w"):
            minutes = n * 10080
        else:
            minutes = n
    if not math.isfinite(minutes):
        raise ValidationError("Duration must be a finite number.")
    whole = math.ceil(minutes)
    if whole < 1 or whole > MAX_TIMEOUT_MINUTES:
        raise ValidationError(f"Timeout must be between 1 and {MAX_TIMEOUT_MINUTES} minutes (got {whole}).")
    return whole


class BoundedDict(Generic[K, V]):
    """A dict that forgets its oldest entries once it holds ``max_size`` items."""

    def __init__(self, max_size: int) -> None:
        self._max = max_size
        self._d: OrderedDict[K, V] = OrderedDict()

    def __len__(self) -> int:
        return len(self._d)

    def __contains__(self, key: object) -> bool:
        return key in self._d

    def get(self, key: K, default: V | None = None) -> V | None:
        return self._d.get(key, default)

    def set(self, key: K, value: V) -> None:
        if key in self._d:
            del self._d[key]
        self._d[key] = value
        while len(self._d) > self._max:
            self._d.popitem(last=False)

    __setitem__ = set

    def __getitem__(self, key: K) -> V:
        return self._d[key]

    def pop(self, key: K, default: V | None = None) -> V | None:
        return self._d.pop(key, default)

    def clear(self) -> None:
        self._d.clear()

    def values(self) -> Iterator[V]:
        return iter(list(self._d.values()))

    def items(self) -> Iterator[tuple[K, V]]:
        return iter(list(self._d.items()))


def backoff_delay(attempt: int, min_delay: float, max_delay: float) -> float:
    """Exponential backoff with jitter: ``min * 2**attempt``, capped, randomised to 50-100%."""
    base = min(max_delay, min_delay * 2 ** min(attempt, 30))
    return base * (0.5 + random.random() * 0.5)


def to_jsonable(obj: Any) -> Any:
    """Turns events, messages and dataclasses into something ``json.dumps`` accepts."""
    if obj is None or isinstance(obj, (str, int, float, bool)):
        return obj
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    if isinstance(obj, enum.Enum):
        return to_jsonable(obj.value)
    if hasattr(obj, "to_dict") and callable(obj.to_dict):
        return to_jsonable(obj.to_dict())
    if dataclasses.is_dataclass(obj) and not isinstance(obj, type):
        return {f.name: to_jsonable(getattr(obj, f.name)) for f in dataclasses.fields(obj) if f.name != "raw"}
    if isinstance(obj, dict):
        return {str(k): to_jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple, set, frozenset)):
        return [to_jsonable(v) for v in obj]
    if isinstance(obj, bytes):
        return obj.decode("utf-8", "replace")
    if isinstance(obj, BaseException):
        return {"type": type(obj).__name__, "message": str(obj)}
    return repr(obj)


def as_dict(v: Any) -> dict[str, Any]:
    """``v`` if it is a dict, else an empty one (for loosely typed JSON)."""
    return v if isinstance(v, dict) else {}
