"""Immutable RAW persistence for hydrated Gmail messages."""

from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any, cast
from uuid import UUID

from pyingestkit.artifacts.base import ArtifactStore
from pyingestkit.artifacts.naming import safe_component
from pyingestkit.artifacts.raw import RawArtifact
from pyingestkit.core.exceptions import StorageError

from gmail_ingestion.normalization.text_bodies import with_text_bodies

from .private_artifact_store import quarantine_unreadable

_JOB_ID = "gmail.messages"


class RawMessageWriter:
    """Persist one users.messages.get(full) response as immutable RAW JSON."""

    def __init__(self, store: ArtifactStore, *, job_id: str = _JOB_ID) -> None:
        self.store = store
        self.job_id = job_id

    def exists(self, run_id: UUID, message_id: str) -> bool:
        """Return whether immutable RAW already exists for this run/message."""
        try:
            self.read(run_id, message_id)
        except (StorageError, ValueError):
            return False
        return True

    def read(self, run_id: UUID, message_id: str) -> Mapping[str, Any]:
        """Read and validate one persisted RAW message JSON object."""
        relative_path = f"raw/{safe_component(self._name(message_id))}"
        raw = self.store.read_bytes(self.store.uri_for(self.job_id, run_id, relative_path))
        try:
            payload = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"RAW Gmail message {message_id!r} is not valid JSON") from exc
        if not isinstance(payload, dict):
            raise ValueError(f"RAW Gmail message {message_id!r} must be a JSON object")
        if payload.get("id") != message_id:
            raise ValueError(f"RAW Gmail message {message_id!r} has an inconsistent source id")
        return cast(Mapping[str, Any], payload)

    def write(
        self,
        run_id: UUID,
        message_id: str,
        payload: Mapping[str, Any],
    ) -> RawArtifact:
        """Write create-once JSON through the PyIngestKit ArtifactStore."""
        source_id = payload.get("id")
        if source_id != message_id:
            raise ValueError("Hydrated Gmail message id does not match requested message_id")
        data = (
            json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True, default=str) + "\n"
        ).encode("utf-8")
        relative_path = f"raw/{safe_component(self._name(message_id))}"
        if self._is_unreadable(run_id, message_id):
            quarantine_unreadable(self.store, self.job_id, run_id, relative_path)
        return self.store.write_raw(
            self.job_id,
            run_id,
            name=self._name(message_id),
            data=data,
            source_uri=f"gmail://users/me/messages/{message_id}?format=full",
            content_type="application/json",
        )

    def write_bodies(
        self, run_id: UUID, message_id: str, bodies: Mapping[str, str]
    ) -> None:
        """Persist text bodies that Gmail served apart, keyed by attachmentId.

        They live beside the RAW message, which stays exactly as Gmail returned it.
        """
        self.store.write_json(
            self.job_id,
            run_id,
            self._bodies_path(message_id),
            {"message_id": message_id, "bodies": dict(bodies)},
        )

    def read_bodies(self, run_id: UUID, message_id: str) -> dict[str, str]:
        """Return separately served text bodies, or an empty mapping."""
        uri = self.store.uri_for(self.job_id, run_id, self._bodies_path(message_id))
        try:
            payload = json.loads(self.store.read_bytes(uri))
        except StorageError:
            return {}
        except ValueError as exc:
            raise ValueError(f"Separate bodies of {message_id!r} are not valid JSON") from exc
        return cast(dict[str, str], payload["bodies"])

    def read_complete(self, run_id: UUID, message_id: str) -> Mapping[str, Any]:
        """Read a RAW message with its separately served text bodies put back in place."""
        payload = self.read(run_id, message_id)
        bodies = self.read_bodies(run_id, message_id)
        return with_text_bodies(payload, bodies) if bodies else payload

    def copy(self, source_run_id: UUID, target_run_id: UUID, message_id: str) -> None:
        """Carry one message, bodies included, from an earlier run into this one."""
        payload = self.read(source_run_id, message_id)
        bodies = self.read_bodies(source_run_id, message_id)
        if bodies:
            self.write_bodies(target_run_id, message_id, bodies)
        self.write(target_run_id, message_id, payload)

    def _is_unreadable(self, run_id: UUID, message_id: str) -> bool:
        try:
            self.read(run_id, message_id)
        except ValueError:
            return True
        except StorageError:
            return False
        return False

    @staticmethod
    def _bodies_path(message_id: str) -> str:
        return f"bodies/{safe_component(f'message-{message_id}-bodies.json')}"

    @staticmethod
    def _name(message_id: str) -> str:
        if not message_id:
            raise ValueError("message_id must not be empty")
        return f"message-{message_id}-full.json"
