"""In-memory Gmail mailbox and local stores used by the end-to-end regression tests."""

from __future__ import annotations

import base64
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any
from uuid import UUID

from pyingestkit.artifacts.filesystem import LocalArtifactStore

from gmail_ingestion.api import (
    GmailApiError,
    GmailHistoryExpiredError,
    GmailMessageNotFoundError,
)
from gmail_ingestion.application import (
    FullMessageSnapshot,
    IncrementalHistorySync,
    ProjectCurrentState,
    ReliableIncrementalSync,
)
from gmail_ingestion.application.bootstrap_projection_baseline import (
    LegacyRawBaselineBootstrapper,
)
from gmail_ingestion.domain import GmailCheckpoint
from gmail_ingestion.persistence import (
    LocalCheckpointStore,
    LocalHistoryReceiptStore,
    LocalProjectionStore,
)
from gmail_ingestion.persistence.projection_dataset_store import LocalProjectionDatasetStore

ACCOUNT_ID = "acct_0123456789abcdef01234567"


def b64(value: str | bytes) -> str:
    raw = value.encode() if isinstance(value, str) else value
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def message(
    message_id: str,
    *,
    subject: str = "subject",
    sender: str = "a@example.com",
    labels: Sequence[str] = ("INBOX",),
    history_id: str = "50",
    thread_id: str | None = None,
    payload: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    return {
        "id": message_id,
        "threadId": thread_id or f"t-{message_id}",
        "historyId": history_id,
        "internalDate": "1700000000000",
        "labelIds": list(labels),
        "snippet": "x",
        "sizeEstimate": 10,
        "payload": payload
        or {
            "partId": "",
            "mimeType": "text/plain",
            "filename": "",
            "headers": [
                {"name": "Subject", "value": subject},
                {"name": "From", "value": sender},
            ],
            "body": {"size": 3, "data": b64("abc")},
        },
    }


def _reference(message_id: str) -> dict[str, str]:
    return {"id": message_id, "threadId": f"t-{message_id}"}


def added(history_id: int, message_id: str) -> dict[str, Any]:
    return {"id": str(history_id), "messagesAdded": [{"message": _reference(message_id)}]}


def deleted(history_id: int, message_id: str) -> dict[str, Any]:
    return {"id": str(history_id), "messagesDeleted": [{"message": _reference(message_id)}]}


def labels_changed(
    history_id: int,
    message_id: str,
    *,
    add: Sequence[str] = (),
    remove: Sequence[str] = (),
) -> dict[str, Any]:
    record: dict[str, Any] = {"id": str(history_id)}
    reference = _reference(message_id)
    if add:
        record["labelsAdded"] = [{"message": reference, "labelIds": list(add)}]
    if remove:
        record["labelsRemoved"] = [{"message": reference, "labelIds": list(remove)}]
    return record


class FakeMailbox:
    """Behaves like the subset of the Gmail API client used by the connector."""

    def __init__(self, messages: Sequence[dict[str, Any]], *, history_id: str = "100") -> None:
        self.stored = {item["id"]: item for item in messages}
        self.history_id = history_id
        self.history_records: list[dict[str, Any]] = []
        self.failures: dict[str, list[Exception]] = {}
        self.calls: list[str] = []
        self.phantom_ids: list[str] = []
        self.history_expired = False
        self.attachment_data: dict[str, str] = {}
        self.messages = self
        self.history = self
        self.attachments = self

    def _call(self, name: str) -> None:
        self.calls.append(name)
        pending = self.failures.get(name)
        if pending:
            raise pending.pop(0)

    def get_profile(self) -> dict[str, Any]:
        self._call("profile")
        return {
            "emailAddress": "me@example.com",
            "messagesTotal": len(self.stored),
            "threadsTotal": 1,
            "historyId": self.history_id,
        }

    def list_messages(self, **options: Any) -> dict[str, Any]:
        self._call("list")
        visible = [
            item["id"]
            for item in self.stored.values()
            if options.get("include_spam_trash") or not {"SPAM", "TRASH"} & set(item["labelIds"])
        ]
        return {
            "messages": [
                {"id": item, "threadId": self.stored.get(item, {}).get("threadId", f"t-{item}")}
                for item in (*visible, *self.phantom_ids)
            ]
        }

    def get_message(self, message_id: str, *, format: str = "full") -> dict[str, Any]:
        self._call(message_id)
        if message_id not in self.stored:
            raise GmailMessageNotFoundError(f"404 {message_id}")
        return self.stored[message_id]

    def list_history(self, *, start_history_id: str, **_: Any) -> dict[str, Any]:
        self._call("history")
        if self.history_expired:
            raise GmailHistoryExpiredError("404")
        return {
            "history": [
                record
                for record in self.history_records
                if int(record["id"]) > int(start_history_id)
            ],
            "historyId": self.history_id,
        }

    def get_attachment(self, message_id: str, attachment_id: str) -> dict[str, Any]:
        self._call(f"attachment:{attachment_id}")
        if attachment_id not in self.attachment_data:
            raise GmailApiError("missing attachment")
        return {"data": self.attachment_data[attachment_id]}


class _CredentialStore:
    def verify_account_email(self, *_: Any) -> None:
        return None


class _Provider:
    store = _CredentialStore()

    def load(self, account_id: str | None = None) -> tuple[str, object]:
        return account_id or ACCOUNT_ID, object()


class Workspace:
    """Local stores plus one-line access to every pipeline stage."""

    def __init__(self, root: Path, mailbox: FakeMailbox) -> None:
        self.root = root
        self.mailbox = mailbox
        self.provider: Any = _Provider()
        self.artifacts = LocalArtifactStore(root / "artifacts")
        self.checkpoints = LocalCheckpointStore(root / "control")
        self.receipts = LocalHistoryReceiptStore(root / "control")
        self.projections = LocalProjectionStore(root / "control")
        self.waits: list[float] = []
        self.range_size = 1000

    def client(self, **_: Any) -> Any:
        return self.mailbox

    def snapshot(self, **options: Any) -> Any:
        return self.snapshot_runner().run(**options)

    def snapshot_runner(self, *_: Any, **__: Any) -> FullMessageSnapshot:
        return FullMessageSnapshot(
            self.provider,
            self.artifacts,
            client_factory=self.client,
            retry_sleep=self.waits.append,
        )

    def baseline(self, **options: Any) -> UUID:
        """Snapshot, commit its frontier, and publish the projection baseline."""
        result = self.snapshot(**options)
        self.commit(result.run_id, result.history_start)
        self.bootstrap(result.run_id)
        return result.run_id

    def commit(self, run_id: UUID, history_id: str) -> None:
        candidate = GmailCheckpoint.candidate(
            account_id=ACCOUNT_ID,
            history_id=history_id,
            run_id=run_id,
            dataset_version=str(run_id),
        )
        self.checkpoints.save_candidate(candidate)
        self.checkpoints.commit(candidate)

    def bootstrap(self, run_id: UUID) -> Any:
        return LegacyRawBaselineBootstrapper(self.artifacts).run(
            account_id=ACCOUNT_ID,
            snapshot_run_id=run_id,
            email_address="me@example.com",
        )

    def incremental(self, **options: Any) -> Any:
        return IncrementalHistorySync(
            self.provider,
            self.artifacts,
            self.checkpoints,
            receipt_store=self.receipts,
            client_factory=self.client,
            retry_sleep=self.waits.append,
        ).run(**options)

    def reliable(self, **options: Any) -> Any:
        return ReliableIncrementalSync(
            self.provider,
            self.artifacts,
            self.checkpoints,
            receipt_store=self.receipts,
            client_factory=self.client,
            snapshot_factory=self.snapshot_runner,
            retry_sleep=self.waits.append,
        ).run(**options)

    def project(self, baseline: UUID, *deltas: UUID, **options: Any) -> Any:
        projector = ProjectCurrentState(
            self.artifacts,
            self.projections,
            receipt_store=self.receipts,
        )
        projector.materializer.range_size = self.range_size
        return projector.run(
            account_id=ACCOUNT_ID,
            baseline_run_id=baseline,
            baseline_dataset_version=str(baseline),
            delta_run_ids=tuple(deltas),
            **options,
        )

    def current(self, result: Any, table: str = "messages") -> list[dict[str, Any]]:
        return LocalProjectionDatasetStore(self.projections).read_version(
            ACCOUNT_ID, result.projection_id, table_names=(table,)
        )[table]

    def current_ids(self, result: Any) -> list[str]:
        return sorted(row["message_id"] for row in self.current(result))
