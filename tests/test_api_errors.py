"""Retry classification of Google SDK failures."""

import json

import httplib2
import pytest
from google.auth.exceptions import RefreshError, TransportError
from googleapiclient.errors import HttpError

from gmail_ingestion.api import GmailApiClient, GmailApiError


class _Request:
    def __init__(self, error: Exception) -> None:
        self.error = error

    def __getattr__(self, _: str) -> object:
        return lambda **__: self

    def execute(self) -> object:
        raise self.error


def _http_error(status: int, reason: str = "", **headers: str) -> HttpError:
    content = json.dumps({"error": {"errors": [{"reason": reason}]}}).encode()
    return HttpError(httplib2.Response({"status": status, **headers}), content)


@pytest.mark.parametrize(
    ("error", "transient"),
    [
        (_http_error(429), True),
        (_http_error(503), True),
        (_http_error(403, "userRateLimitExceeded"), True),
        (_http_error(403, "insufficientPermissions"), False),
        (_http_error(400), False),
        (TimeoutError("timed out"), True),
        (TransportError("connection reset"), True),
        (RefreshError("invalid_grant"), False),
    ],
)
def test_only_transient_failures_are_retryable(error: Exception, transient: bool) -> None:
    with pytest.raises(GmailApiError) as caught:
        GmailApiClient(service=_Request(error)).messages.list_messages()

    assert caught.value.transient is transient


def test_retry_after_header_is_preserved() -> None:
    error = _http_error(429, **{"retry-after": "7"})

    with pytest.raises(GmailApiError) as caught:
        GmailApiClient(service=_Request(error)).messages.list_messages()

    assert caught.value.retry_after == "7"
