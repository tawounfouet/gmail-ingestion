"""Persistence for incremental reducer effects."""

from __future__ import annotations

from datetime import datetime
from uuid import UUID

from pyingestkit.artifacts.base import ArtifactStore
from pyingestkit.artifacts.naming import safe_component
from pyingestkit.core.exceptions import StorageError

from gmail_ingestion.sync import MessageLabelMutation, MessageTombstone

_HISTORY_JOB_ID = "gmail.history"


class IncrementalMutationWriter:
    """Persist deterministic tombstone and label-relation mutation artifacts."""

    def __init__(self, store: ArtifactStore, *, job_id: str = _HISTORY_JOB_ID) -> None:
        self.store = store
        self.job_id = job_id

    def write_tombstone(self, tombstone: MessageTombstone) -> str:
        path = self.store.write_json(
            self.job_id,
            tombstone.run_id,
            f"message_tombstones/{tombstone.source_event_id}.json",
            tombstone.to_payload(),
        )
        return str(path)

    def write_unavailable_message(
        self, run_id: UUID, message_id: str, *, observed_at: datetime
    ) -> None:
        """Record that Gmail answered 404 when this run tried to hydrate a message."""
        self.store.write_json(
            self.job_id,
            run_id,
            _unavailable_path(message_id),
            {"message_id": message_id, "observed_at": observed_at.isoformat()},
        )

    def is_unavailable_message(self, run_id: UUID, message_id: str) -> bool:
        """Return whether this run proved that a message no longer existed."""
        try:
            self.store.read_bytes(
                self.store.uri_for(self.job_id, run_id, _unavailable_path(message_id))
            )
        except StorageError:
            return False
        return True

    def write_label_mutation(self, mutation: MessageLabelMutation) -> str:
        path = self.store.write_json(
            self.job_id,
            mutation.run_id,
            f"message_label_mutations/{mutation.source_event_id}.json",
            mutation.to_payload(),
        )
        return str(path)


def _unavailable_path(message_id: str) -> str:
    return f"unavailable_messages/{safe_component(message_id)}.json"
