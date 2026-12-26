"""Shared Gmail request retries and complete-message hydration."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from functools import partial
from typing import Any, Protocol, TypeVar
from uuid import UUID

from pyingestkit.retry import RetryPolicy, parse_retry_after

from gmail_ingestion.api import GmailApiError
from gmail_ingestion.normalization.text_bodies import separate_text_bodies
from gmail_ingestion.persistence import RawMessageWriter

T = TypeVar("T")
SleepFn = Callable[[float], None]

DEFAULT_MAX_ATTEMPTS = 5


class _MessagesApi(Protocol):
    def get_message(self, message_id: str, *, format: str = "full") -> Mapping[str, Any]: ...


class AttachmentsApiProtocol(Protocol):
    def get_attachment(self, message_id: str, attachment_id: str) -> Mapping[str, Any]: ...


class _MessageClient(Protocol):
    @property
    def messages(self) -> _MessagesApi: ...

    @property
    def attachments(self) -> AttachmentsApiProtocol: ...


def build_retry_policy(max_attempts: int, sleep: SleepFn | None = None) -> RetryPolicy:
    """Return the exponential backoff used for every Gmail read."""
    kwargs: dict[str, Any] = {
        "max_attempts": max_attempts,
        "initial_delay_seconds": 1.0,
        "max_delay_seconds": 30.0,
        "jitter": True,
    }
    if sleep is not None:
        kwargs["sleep"] = sleep
    return RetryPolicy(**kwargs)


def call_gmail(retry: RetryPolicy, operation: Callable[[], T]) -> T:
    """Execute one Gmail read, repeating it only when the failure is transient."""
    return retry.execute(operation, should_retry=_is_transient, retry_after=_retry_after)


def fetch_message(
    client: _MessageClient,
    retry: RetryPolicy,
    message_id: str,
) -> tuple[Mapping[str, Any], dict[str, str]]:
    """Fetch a message plus the large text bodies Gmail serves separately.

    A body Gmail definitively refuses is left out: the message stays usable and its
    analysis carries a warning. A transient failure fails the whole message instead.
    """
    payload = call_gmail(retry, lambda: client.messages.get_message(message_id, format="full"))
    bodies: dict[str, str] = {}
    for attachment_id in separate_text_bodies(payload):
        try:
            data = call_gmail(
                retry, partial(client.attachments.get_attachment, message_id, attachment_id)
            ).get("data")
        except GmailApiError as exc:
            if exc.transient:
                raise
            continue
        if isinstance(data, str):
            bodies[attachment_id] = data
    return payload, bodies


def store_message(
    writer: RawMessageWriter,
    run_id: UUID,
    message_id: str,
    payload: Mapping[str, Any],
    bodies: Mapping[str, str],
) -> None:
    """Persist bodies first: the RAW message is what marks the hydration as complete."""
    if bodies:
        writer.write_bodies(run_id, message_id, bodies)
    writer.write(run_id, message_id, payload)


def _is_transient(exc: BaseException) -> bool:
    return isinstance(exc, GmailApiError) and exc.transient


def _retry_after(exc: BaseException) -> float | None:
    return parse_retry_after(exc.retry_after) if isinstance(exc, GmailApiError) else None
