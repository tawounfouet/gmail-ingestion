"""Text bodies that Gmail serves through a separate attachment request."""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from typing import Any

from .header_parser import parse_headers_tolerant

_TEXT_TYPES = frozenset({"text/plain", "text/html"})


def is_text_body(mime_type: str, filename: str, disposition: str | None) -> bool:
    """Whether a MIME part is message text rather than an attached document."""
    return mime_type in _TEXT_TYPES and not filename and disposition != "attachment"


def separate_text_bodies(message: Mapping[str, Any]) -> tuple[str, ...]:
    """Return the attachmentId of each large text body omitted from messages.get."""
    root = message.get("payload")
    if not isinstance(root, Mapping):
        return ()
    return tuple(
        str(part["body"]["attachmentId"]) for part in _parts(root) if _is_separate(part)
    )


def with_text_bodies(message: Mapping[str, Any], bodies: Mapping[str, str]) -> Mapping[str, Any]:
    """Return a copy of the message whose separately served bodies are filled in."""
    root = message.get("payload")
    if not isinstance(root, Mapping):
        return message
    return {**message, "payload": _fill(root, bodies)}


def _fill(part: Mapping[str, Any], bodies: Mapping[str, str]) -> dict[str, Any]:
    result = dict(part)
    if _is_separate(part):
        data = bodies.get(part["body"]["attachmentId"])
        if data is not None:
            result["body"] = {**part["body"], "data": data}
    children = part.get("parts")
    if isinstance(children, Sequence) and not isinstance(children, (str, bytes)):
        result["parts"] = [
            _fill(child, bodies) if isinstance(child, Mapping) else child for child in children
        ]
    return result


def _parts(part: Mapping[str, Any]) -> Iterator[Mapping[str, Any]]:
    yield part
    children = part.get("parts")
    if isinstance(children, Sequence) and not isinstance(children, (str, bytes)):
        for child in children:
            if isinstance(child, Mapping):
                yield from _parts(child)


def _is_separate(part: Mapping[str, Any]) -> bool:
    body = part.get("body")
    if not isinstance(body, Mapping) or body.get("data"):
        return False
    attachment_id = body.get("attachmentId")
    if not isinstance(attachment_id, str) or not attachment_id:
        return False
    if not isinstance(part.get("headers"), (list, tuple, type(None))):
        return False
    headers, _ = parse_headers_tolerant(part.get("headers"))
    disposition = (headers.first("content-disposition") or "").split(";", 1)[0].strip().lower()
    return is_text_body(
        str(part.get("mimeType") or "").lower(), str(part.get("filename") or ""), disposition
    )
