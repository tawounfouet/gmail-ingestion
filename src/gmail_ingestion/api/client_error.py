"""Shared Gmail API exceptions and Google SDK error classification."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

from google.auth.exceptions import RefreshError

_TRANSIENT_STATUS_CODES = frozenset({408, 425, 429, 500, 502, 503, 504})
_RATE_LIMIT_REASONS = frozenset(
    {"rateLimitExceeded", "userRateLimitExceeded", "backendError"}
)


class GmailApiError(RuntimeError):
    """Safe connector-level Gmail API error.

    ``transient`` tells retry policies whether repeating the same request can succeed.
    It is derived from the HTTP status, and an error without any status (connection
    reset, timeout) is considered transient.
    """

    def __init__(
        self,
        message: str = "",
        *,
        status_code: int | None = None,
        transient: bool | None = None,
        retry_after: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retry_after = retry_after
        self.transient = (
            transient
            if transient is not None
            else status_code is None or status_code in _TRANSIENT_STATUS_CODES
        )


class GmailMessageNotFoundError(GmailApiError):
    """Raised when a Gmail message disappears before it can be hydrated."""

    def __init__(self, message: str = "") -> None:
        super().__init__(message, status_code=404)


def api_error(message: str, exc: BaseException) -> GmailApiError:
    """Map a Google SDK failure to a safe error that keeps its retry semantics."""
    status = http_status(exc)
    transient: bool | None = None
    if status == 403:
        # Gmail reports per-user rate limits as 403 as well as 429.
        transient = bool(_RATE_LIMIT_REASONS & _error_reasons(exc))
    elif isinstance(exc, RefreshError):
        # An expired or revoked grant never heals by itself.
        transient = bool(exc.retryable)
    return GmailApiError(
        message,
        status_code=status,
        transient=transient,
        retry_after=_retry_after(exc),
    )


def http_status(exc: BaseException) -> int | None:
    """Return the HTTP status carried by a Google SDK exception, when there is one."""
    response = getattr(exc, "resp", None)
    for value in (getattr(response, "status", None), getattr(exc, "status_code", None)):
        if isinstance(value, bool):
            continue
        if isinstance(value, int):
            return value
        if isinstance(value, str) and value.isdecimal():
            return int(value)
    return None


def _retry_after(exc: BaseException) -> str | None:
    response = getattr(exc, "resp", None)
    if not isinstance(response, Mapping):
        return None
    value = response.get("retry-after")
    return value if isinstance(value, str) else None


def _error_reasons(exc: BaseException) -> set[str]:
    content = getattr(exc, "content", None)
    if not isinstance(content, (bytes, str)):
        return set()
    try:
        payload: Any = json.loads(content)
        errors = payload["error"]["errors"]
        return {item["reason"] for item in errors if isinstance(item["reason"], str)}
    except (KeyError, TypeError, ValueError):
        return set()
