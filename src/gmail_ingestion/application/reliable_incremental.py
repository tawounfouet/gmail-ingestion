"""Reliability orchestration for snapshot bootstrap and History catch-up."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol
from uuid import UUID, uuid4

from pyingestkit.artifacts.base import ArtifactStore

from gmail_ingestion.api import GmailApiClient
from gmail_ingestion.auth.provider import GmailOAuthProvider
from gmail_ingestion.domain import GmailCheckpoint
from gmail_ingestion.persistence import (
    GmailCheckpointStore,
    GmailHistoryReceiptStore,
    SnapshotRecoveryStore,
)

from .full_sync import FullMessageSnapshot
from .hydration import DEFAULT_MAX_ATTEMPTS, SleepFn
from .incremental_sync import (
    FullResyncRequiredError,
    IncrementalHistoryResult,
    IncrementalHistorySync,
    MissingCommittedCheckpointError,
)


class FullSnapshotRecoveryError(RuntimeError):
    """Raised when automatic full-snapshot recovery cannot establish a safe baseline."""


class SnapshotResultProtocol(Protocol):
    run_id: UUID
    account_id: str
    history_start: str | None
    manifest_status: str


# Gmail keeps History for about a week: an older snapshot frontier would be rejected.
_RECOVERY_SNAPSHOT_MAX_AGE = timedelta(days=6)

SnapshotFactory = Callable[..., Any]
ClientFactory = Callable[..., GmailApiClient]


@dataclass(frozen=True, slots=True)
class ReliableIncrementalResult:
    """Outcome of strict incremental sync plus optional full-snapshot recovery."""

    incremental: IncrementalHistoryResult
    recovered_with_full_snapshot: bool
    full_snapshot_run_id: UUID | None = None
    bootstrap_history_id: str | None = None


class ReliableIncrementalSync:
    """Recover a missing/expired cursor using Full Snapshot then deterministic catch-up."""

    def __init__(
        self,
        provider: GmailOAuthProvider,
        artifact_store: ArtifactStore,
        checkpoint_store: GmailCheckpointStore,
        *,
        receipt_store: GmailHistoryReceiptStore | None = None,
        client_factory: ClientFactory = GmailApiClient,
        snapshot_factory: SnapshotFactory = FullMessageSnapshot,
        max_attempts: int = DEFAULT_MAX_ATTEMPTS,
        retry_sleep: SleepFn | None = None,
    ) -> None:
        self.max_attempts = max_attempts
        self.retry_sleep = retry_sleep
        self.provider = provider
        self.artifact_store = artifact_store
        self.checkpoint_store = checkpoint_store
        self.receipt_store = receipt_store
        self.client_factory = client_factory
        self.snapshot_factory = snapshot_factory

    def run(
        self,
        account_id: str | None = None,
        *,
        run_id: UUID | None = None,
        max_results: int = 500,
        auto_full_resync: bool = True,
        snapshot_max_results: int = 500,
        snapshot_max_workers: int = 4,
        snapshot_run_id: UUID | None = None,
    ) -> ReliableIncrementalResult:
        core = self._core()
        try:
            incremental = core.run(
                account_id,
                run_id=run_id,
                max_results=max_results,
            )
            return ReliableIncrementalResult(
                incremental=incremental,
                recovered_with_full_snapshot=False,
            )
        except (MissingCommittedCheckpointError, FullResyncRequiredError):
            if not auto_full_resync:
                raise

        resolved, _ = self.provider.load(account_id)
        actual_snapshot_run_id = snapshot_run_id or self._recovery_snapshot(resolved)
        snapshot_runner = self.snapshot_factory(
            self.provider,
            self.artifact_store,
            client_factory=self.client_factory,
        )
        snapshot = snapshot_runner.run(
            account_id,
            run_id=actual_snapshot_run_id,
            max_results=snapshot_max_results,
            max_workers=snapshot_max_workers,
        )
        if snapshot.run_id != actual_snapshot_run_id:
            raise FullSnapshotRecoveryError(
                "Full snapshot recovery returned an unexpected run_id; "
                f"expected={actual_snapshot_run_id}, actual={snapshot.run_id}"
            )
        if snapshot.manifest_status != "COMPLETED":
            raise FullSnapshotRecoveryError(
                "Full snapshot recovery did not complete cleanly; "
                f"status={snapshot.manifest_status!r}, run_id={snapshot.run_id}. "
                "Run the same command again to fetch only what is missing"
            )
        if snapshot.history_start is None:
            raise FullSnapshotRecoveryError(
                "Full snapshot recovery did not capture a Gmail history baseline"
            )

        bootstrap = GmailCheckpoint.candidate(
            account_id=snapshot.account_id,
            history_id=snapshot.history_start,
            run_id=snapshot.run_id,
            dataset_version=str(snapshot.run_id),
        )
        self.checkpoint_store.save_candidate(bootstrap)
        self.checkpoint_store.commit(
            bootstrap,
            require_no_committed=True,
        )
        if isinstance(self.checkpoint_store, SnapshotRecoveryStore):
            self.checkpoint_store.clear_recovery_snapshot(snapshot.account_id)

        incremental = self._core().run(
            snapshot.account_id,
            run_id=run_id,
            max_results=max_results,
        )
        return ReliableIncrementalResult(
            incremental=incremental,
            recovered_with_full_snapshot=True,
            full_snapshot_run_id=snapshot.run_id,
            bootstrap_history_id=snapshot.history_start,
        )

    def _recovery_snapshot(self, account_id: str) -> UUID:
        """Resume the interrupted recovery snapshot, or register a new one."""
        store = self.checkpoint_store
        if not isinstance(store, SnapshotRecoveryStore):
            return uuid4()
        now = datetime.now(UTC)
        pending = store.load_recovery_snapshot(account_id)
        if pending is not None and now - pending[1] < _RECOVERY_SNAPSHOT_MAX_AGE:
            return pending[0]
        run_id = uuid4()
        store.save_recovery_snapshot(account_id, run_id, started_at=now)
        return run_id

    def _core(self) -> IncrementalHistorySync:
        return IncrementalHistorySync(
            self.provider,
            self.artifact_store,
            self.checkpoint_store,
            receipt_store=self.receipt_store,
            client_factory=self.client_factory,
            max_attempts=self.max_attempts,
            retry_sleep=self.retry_sleep,
        )
