"""Every error this library raises or emits is a :class:`KickChatError` with a stable ``code``."""

from __future__ import annotations

from typing import Any


class KickChatError(Exception):
    """Base class of every error this library raises or emits."""

    code: str = "KICK_ERROR"

    def __init__(self, message: str, *, cause: BaseException | None = None, code: str | None = None) -> None:
        super().__init__(message)
        if code is not None:
            self.code = code
        if cause is not None:
            self.__cause__ = cause

    @property
    def message(self) -> str:
        return str(self)


class ResolveError(KickChatError):
    """Could not turn a channel slug into a chatroom id."""

    code = "RESOLVE_FAILED"


class ChannelNotFoundError(ResolveError):
    code = "CHANNEL_NOT_FOUND"


class BlockedError(ResolveError):
    """Kick (Cloudflare) refused the request, usually a 403 on the unofficial API."""

    code = "BLOCKED"


class AuthError(KickChatError):
    """Missing, invalid, expired or revoked token (or a failed OAuth exchange)."""

    code = "AUTH"

    def __init__(
        self, message: str, *, status: int | None = None, cause: BaseException | None = None, code: str | None = None
    ) -> None:
        super().__init__(message, cause=cause, code=code)
        self.status = status


class ValidationError(KickChatError):
    """You passed something Kick would reject; caught locally before any request is made."""

    code = "INVALID_ARGUMENT"


class KickApiError(KickChatError):
    """Kick's API answered with an error status."""

    code = "API_ERROR"

    def __init__(
        self, message: str, status: int, body: str = "", *, cause: BaseException | None = None, code: str | None = None
    ) -> None:
        super().__init__(message, cause=cause, code=code)
        self.status = status
        self.body = body


class KickPermissionError(KickApiError):
    """HTTP 403: the token lacks a scope, or the account is not allowed to do this in that channel."""

    code = "FORBIDDEN"

    def __init__(self, message: str, status: int, body: str = "", missing_scope: str | None = None) -> None:
        super().__init__(message, status, body)
        self.missing_scope = missing_scope


class NotFoundError(KickApiError):
    """HTTP 404 from the official API (unknown message, user or channel)."""

    code = "NOT_FOUND"


class RateLimitError(KickApiError):
    """HTTP 429. ``retry_after`` (seconds) is Kick's hint when it sent one."""

    code = "RATE_LIMITED"

    def __init__(self, message: str, status: int, body: str = "", retry_after: float | None = None) -> None:
        super().__init__(message, status, body)
        self.retry_after = retry_after


class KickConnectionError(KickChatError):
    """WebSocket / network level failure."""

    code = "CONNECTION"


class RequestTimeoutError(KickChatError):
    """An HTTP request exceeded its timeout."""

    code = "TIMEOUT"


class QueueFullError(KickChatError):
    """Outgoing message queue is full (you are sending faster than Kick lets you)."""

    code = "QUEUE_FULL"


class WebhookError(KickChatError):
    """A webhook delivery could not be verified or understood."""

    code = "WEBHOOK"


class CommandError(KickChatError):
    """Base class of command-framework errors (not found, bad argument, cooldown...)."""

    code = "COMMAND"


def to_error(value: Any) -> Exception:
    """Anything raised becomes a real ``Exception``."""
    if isinstance(value, Exception):
        return value
    return KickChatError(
        value if isinstance(value, str) else repr(value), cause=value if isinstance(value, BaseException) else None
    )
