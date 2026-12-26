"""Application service for deterministic Gmail current-state materialization."""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from typing import Any
from uuid import UUID

from pyingestkit.artifacts.base import ArtifactStore

from gmail_ingestion._version import __version__
from gmail_ingestion.domain import (
    SPAM_TRASH_LABEL_IDS,
    GmailAccount,
    GmailHistoryEvent,
    GmailHistoryEventType,
    HistoryProcessingStatus,
)
from gmail_ingestion.manifest import ManifestWriter
from gmail_ingestion.normalization import normalize_snapshot
from gmail_ingestion.persistence.history_receipt_store import GmailHistoryReceiptStore
from gmail_ingestion.persistence.incremental_mutation_writer import IncrementalMutationWriter
from gmail_ingestion.persistence.projection_dataset_store import (
    LocalProjectionDatasetStore,
    NormalizedBaselineReader,
    ProjectionDatasetError,
)
from gmail_ingestion.persistence.projection_store import LocalProjectionStore
from gmail_ingestion.persistence.raw_message_writer import RawMessageWriter
from gmail_ingestion.projection.digest import logical_projection_digest
from gmail_ingestion.projection.indexed_message_reducer import IndexedMessageProjectionReducer
from gmail_ingestion.projection.message_delta import (
    CURRENT_PROJECTION_TABLES,
    MESSAGE_PROJECTION_TABLES,
    MessageProjectionResult,
    PreparedMessageDelta,
)
from gmail_ingestion.projection.message_reducer import MessageProjectionReducer
from gmail_ingestion.projection.models import ProjectionPlan, ProjectionStatus
from gmail_ingestion.projection.service import ProjectionFoundationService
from gmail_ingestion.projection.thread_reducer import recompute_threads


class MessageProjectionMaterializationError(RuntimeError):
    """Raised when persisted message deltas cannot produce a safe current-state projection."""


class MessageDeltaProjectionService:
    """Materialize current Gmail state from normalized baseline plus persisted deltas."""

    def __init__(
        self,
        artifact_store: ArtifactStore,
        projection_store: LocalProjectionStore,
        *,
        baseline_reader: NormalizedBaselineReader | None = None,
        dataset_store: LocalProjectionDatasetStore | None = None,
        reducer: MessageProjectionReducer | None = None,
        receipt_store: GmailHistoryReceiptStore | None = None,
    ) -> None:
        self.artifact_store = artifact_store
        self.projection_store = projection_store
        self.foundation = ProjectionFoundationService(projection_store)
        self.baseline_reader = baseline_reader or NormalizedBaselineReader(artifact_store)
        self.dataset_store = dataset_store or LocalProjectionDatasetStore(projection_store)
        self.reducer = reducer
        self.receipt_store = receipt_store
        self.raw_messages = RawMessageWriter(artifact_store)
        self.mutations = IncrementalMutationWriter(artifact_store)
        self.snapshot_manifests = ManifestWriter(artifact_store)

    def materialize(
        self,
        plan: ProjectionPlan,
        events: Sequence[GmailHistoryEvent],
    ) -> MessageProjectionResult:
        """Build and validate a message projection without contacting Gmail."""
        candidate = self.projection_store.load_candidate(plan.account_id, plan.projection_id)
        if candidate is not None:
            if candidate.state.status is ProjectionStatus.FAILED or not (
                candidate.plan.is_same_work(plan)
            ):
                # Never published, so an earlier attempt cannot stand in the way of this one.
                self.projection_store.discard_candidate(plan.account_id, plan.projection_id)
                candidate = None
            else:
                plan = candidate.plan
        if candidate is None:
            candidate = self.foundation.create_candidate(plan, created_at=plan.created_at)

        if candidate.state.status is ProjectionStatus.NEW:
            candidate = self.foundation.begin_build(
                plan.account_id,
                plan.projection_id,
                started_at=plan.created_at,
            )
        elif candidate.state.status is ProjectionStatus.BUILDING:
            recovered = self._recover_complete_candidate(plan, events)
            if recovered is not None:
                return recovered
        elif candidate.state.status is ProjectionStatus.READY:
            rows = self.dataset_store.read_candidate(
                plan.account_id,
                plan.projection_id,
                table_names=CURRENT_PROJECTION_TABLES,
            )
            digest = logical_projection_digest(
                rows,
                table_names=CURRENT_PROJECTION_TABLES,
            )
            if candidate.state.logical_digest != digest:
                raise MessageProjectionMaterializationError(
                    "READY projection candidate data does not match persisted logical digest"
                )
            return _result(
                plan,
                events,
                rows,
                digest,
                duplicate_events_ignored=_duplicate_count(events),
            )
        else:
            raise MessageProjectionMaterializationError(
                f"Projection candidate is not materializable from {candidate.state.status.value}"
            )

        try:
            predecessor = self._extended_projection(plan)
            previous_threads: Sequence[Mapping[str, Any]] = ()
            starting_tables: Mapping[str, Sequence[Mapping[str, Any]]]
            if predecessor is None:
                baseline = self.baseline_reader.read(plan.baseline_run_id, plan.account_id)
                starting_tables = baseline.tables
                account = baseline.account
            else:
                account = self.baseline_reader.read_account(
                    plan.baseline_run_id, plan.account_id
                )
                starting_tables = self.dataset_store.read_version(
                    plan.account_id,
                    predecessor,
                    table_names=CURRENT_PROJECTION_TABLES,
                )
                previous_threads = starting_tables["threads"]
            prepared = self._prepare_deltas(
                plan,
                account,
                events,
                start_history_id=plan.input_checkpoint_history_id,
            )
            rows, duplicates = self._reducer_for(plan).reduce(starting_tables, prepared)
            rows["threads"] = recompute_threads(
                plan.account_id,
                rows["messages"],
                rows["message_recipients"],
                events,
                previous_threads=previous_threads,
            )
            digest = logical_projection_digest(
                rows,
                table_names=CURRENT_PROJECTION_TABLES,
            )
            write_result = self.dataset_store.write_candidate(
                plan.account_id,
                plan.projection_id,
                rows,
                logical_digest=digest,
                table_names=CURRENT_PROJECTION_TABLES,
            )
        except (ProjectionDatasetError, MessageProjectionMaterializationError, ValueError) as exc:
            self._best_effort_fail(plan, str(exc))
            raise MessageProjectionMaterializationError(str(exc)) from exc

        self.foundation.validate_candidate(
            plan.account_id,
            plan.projection_id,
            logical_digest=digest,
        )
        return _result(
            plan,
            events,
            rows,
            digest,
            duplicate_events_ignored=duplicates,
            row_counts=dict(write_result.row_counts),
        )

    def _extended_projection(self, plan: ProjectionPlan) -> str | None:
        """Return the published projection this plan extends, None to start from baseline."""
        if plan.predecessor_projection_id is None:
            return None
        version = self.projection_store.load_version(
            plan.account_id, plan.predecessor_projection_id
        )
        if (
            version is None
            or version.plan.baseline_run_id != plan.baseline_run_id
            or version.plan.projected_checkpoint_history_id != plan.input_checkpoint_history_id
        ):
            return None
        return plan.predecessor_projection_id

    def _reducer_for(self, plan: ProjectionPlan) -> MessageProjectionReducer:
        """Bound Current to the Spam/Trash scope its baseline snapshot was taken with."""
        if self.reducer is not None:
            return self.reducer
        snapshot = self.snapshot_manifests.load_payload(plan.baseline_run_id) or {}
        return IndexedMessageProjectionReducer(
            excluded_label_ids=(
                frozenset() if snapshot.get("include_spam_trash") is True else SPAM_TRASH_LABEL_IDS
            )
        )

    def _recover_complete_candidate(
        self,
        plan: ProjectionPlan,
        events: Sequence[GmailHistoryEvent],
    ) -> MessageProjectionResult | None:
        """Recover a crash after complete candidate data write but before READY transition."""
        manifest = self.dataset_store.read_candidate_manifest(
            plan.account_id,
            plan.projection_id,
        )
        if manifest is None:
            return None
        rows = self.dataset_store.read_candidate(
            plan.account_id,
            plan.projection_id,
            table_names=CURRENT_PROJECTION_TABLES,
        )
        digest = logical_projection_digest(
            rows,
            table_names=CURRENT_PROJECTION_TABLES,
        )
        recorded_digest = manifest.get("logical_digest")
        if not isinstance(recorded_digest, str) or recorded_digest != digest:
            self._best_effort_fail(
                plan,
                "persisted candidate data digest does not match projection-data manifest",
            )
            raise MessageProjectionMaterializationError(
                "persisted candidate data failed digest validation"
            )
        self.foundation.validate_candidate(
            plan.account_id,
            plan.projection_id,
            logical_digest=digest,
        )
        return _result(
            plan,
            events,
            rows,
            digest,
            duplicate_events_ignored=_duplicate_count(events),
        )

    def rebuild_digest(
        self,
        plan: ProjectionPlan,
        events: Sequence[GmailHistoryEvent],
        *,
        start_history_id: str,
    ) -> str:
        """Recompute the target projection logically from the immutable normalized baseline."""
        baseline = self.baseline_reader.read(plan.baseline_run_id, plan.account_id)
        prepared = self._prepare_deltas(
            plan,
            baseline.account,
            events,
            start_history_id=start_history_id,
        )
        rows, _ = self._reducer_for(plan).reduce(baseline.tables, prepared)
        rows["threads"] = recompute_threads(
            plan.account_id,
            rows["messages"],
            rows["message_recipients"],
            events,
        )
        return logical_projection_digest(
            rows,
            table_names=CURRENT_PROJECTION_TABLES,
        )

    def _prepare_deltas(
        self,
        plan: ProjectionPlan,
        account: GmailAccount,
        events: Sequence[GmailHistoryEvent],
        *,
        start_history_id: str,
    ) -> list[PreparedMessageDelta]:
        ordered = sorted(events, key=_event_sort_key)
        later_deleted: set[str] = set()
        superseded_add_ids: set[str] = set()
        for event in reversed(ordered):
            if event.event_type is GmailHistoryEventType.MESSAGE_DELETED:
                later_deleted.add(event.message_id)
            elif (
                event.event_type is GmailHistoryEventType.MESSAGE_ADDED
                and event.message_id in later_deleted
            ):
                superseded_add_ids.add(event.event_id)

        prepared: list[PreparedMessageDelta] = []
        for event in ordered:
            _validate_event(plan, event, start_history_id=start_history_id)
            if not _needs_content(event):
                prepared.append(PreparedMessageDelta(event=event))
                continue
            payload = self._raw_payload(event)
            if payload is not None:
                prepared.append(
                    PreparedMessageDelta(
                        event=event,
                        normalized_rows=_normalize_event(plan, account, event, payload),
                    )
                )
            elif event.event_type is GmailHistoryEventType.LABEL_REMOVED:
                prepared.append(PreparedMessageDelta(event=event))
            elif event.event_id not in superseded_add_ids and not self._is_unavailable(event):
                raise MessageProjectionMaterializationError(
                    f"Persisted RAW message is required for MESSAGE_ADDED {event.message_id!r}"
                )
        return prepared

    def unavailable_messages(self, events: Sequence[GmailHistoryEvent]) -> tuple[str, ...]:
        """List messages Gmail reported but no longer had when they were hydrated."""
        final: dict[str, GmailHistoryEvent] = {}
        for event in sorted(events, key=_event_sort_key):
            if _needs_content(event) or event.event_type is GmailHistoryEventType.MESSAGE_DELETED:
                final[event.message_id] = event
        return tuple(
            sorted(
                message_id
                for message_id, event in final.items()
                if event.event_type is not GmailHistoryEventType.MESSAGE_DELETED
                and self._raw_run_id(event) is None
                and self._is_unavailable(event)
            )
        )

    def _raw_payload(self, event: GmailHistoryEvent) -> Mapping[str, Any] | None:
        run_id = self._raw_run_id(event)
        return None if run_id is None else self.raw_messages.read_complete(run_id, event.message_id)

    def _raw_run_id(self, event: GmailHistoryEvent) -> UUID | None:
        """Find the run holding the message captured for this event.

        Runs written before 0.5.0rc9 may have replayed an event whose RAW stayed in the
        interrupted run that first processed it; the durable receipt names that run.
        """
        return next(
            (
                run_id
                for run_id in self._evidence_runs(event)
                if self.raw_messages.exists(run_id, event.message_id)
            ),
            None,
        )

    def _is_unavailable(self, event: GmailHistoryEvent) -> bool:
        return any(
            self.mutations.is_unavailable_message(run_id, event.message_id)
            for run_id in self._evidence_runs(event)
        )

    def _evidence_runs(self, event: GmailHistoryEvent) -> Iterator[UUID]:
        yield event.run_id
        if self.receipt_store is None:
            return
        receipt = self.receipt_store.load(event.account_id, event.event_id)
        if receipt is not None and receipt.source_run_id != event.run_id:
            yield receipt.source_run_id

    def _best_effort_fail(self, plan: ProjectionPlan, reason: str) -> None:
        candidate = self.projection_store.load_candidate(plan.account_id, plan.projection_id)
        if candidate is None:
            return
        if candidate.state.status not in {ProjectionStatus.NEW, ProjectionStatus.BUILDING}:
            return
        try:
            self.foundation.fail_candidate(
                plan.account_id,
                plan.projection_id,
                reason,
            )
        except Exception:  # noqa: BLE001 - failure evidence must not mask original error
            pass


def _needs_content(event: GmailHistoryEvent) -> bool:
    return event.event_type is GmailHistoryEventType.MESSAGE_ADDED or (
        event.event_type is GmailHistoryEventType.LABEL_REMOVED
        and event.label_id in SPAM_TRASH_LABEL_IDS
    )


def _normalize_event(
    plan: ProjectionPlan,
    account: GmailAccount,
    event: GmailHistoryEvent,
    payload: Mapping[str, Any],
) -> dict[str, list[dict[str, Any]]]:
    normalized = normalize_snapshot(
        account,
        (),
        (payload,),
        ingested_at=event.observed_at,
        dataset_version=plan.projection_id,
        source_connector_version=__version__,
    )
    return {name: normalized.rows(name) for name in MESSAGE_PROJECTION_TABLES}


def _validate_event(
    plan: ProjectionPlan,
    event: GmailHistoryEvent,
    *,
    start_history_id: str,
) -> None:
    if event.account_id != plan.account_id:
        raise MessageProjectionMaterializationError(
            "Projection event belongs to another Gmail account"
        )
    if event.processing_status is not HistoryProcessingStatus.PROCESSED:
        raise MessageProjectionMaterializationError(
            f"Projection requires committed PROCESSED history events: {event.event_id}"
        )
    try:
        input_history = int(start_history_id)
        target_history = int(plan.projected_checkpoint_history_id)
        event_history = int(event.history_id)
    except ValueError as exc:
        raise MessageProjectionMaterializationError(
            "Projection History frontiers must be numeric Gmail history IDs"
        ) from exc
    if target_history < input_history:
        raise MessageProjectionMaterializationError(
            "Projected checkpoint must not precede input checkpoint"
        )
    if not input_history < event_history <= target_history:
        raise MessageProjectionMaterializationError(
            f"Event history id {event.history_id} is outside projection frontier "
            f"({start_history_id}, {plan.projected_checkpoint_history_id}]"
        )


def _result(
    plan: ProjectionPlan,
    events: Sequence[GmailHistoryEvent],
    rows: dict[str, list[dict[str, Any]]],
    digest: str,
    *,
    duplicate_events_ignored: int,
    row_counts: dict[str, int] | None = None,
) -> MessageProjectionResult:
    unique: dict[str, GmailHistoryEvent] = {}
    for event in events:
        unique.setdefault(event.event_id, event)
    return MessageProjectionResult(
        projection_id=plan.projection_id,
        input_history_id=plan.input_checkpoint_history_id,
        projected_history_id=plan.projected_checkpoint_history_id,
        events_seen=len(events),
        duplicate_events_ignored=duplicate_events_ignored,
        messages_added=sum(
            event.event_type is GmailHistoryEventType.MESSAGE_ADDED
            for event in unique.values()
        ),
        messages_deleted=sum(
            event.event_type is GmailHistoryEventType.MESSAGE_DELETED
            for event in unique.values()
        ),
        logical_digest=digest,
        row_counts=row_counts
        or {name: len(rows[name]) for name in CURRENT_PROJECTION_TABLES},
        labels_added=sum(
            event.event_type is GmailHistoryEventType.LABEL_ADDED
            for event in unique.values()
        ),
        labels_removed=sum(
            event.event_type is GmailHistoryEventType.LABEL_REMOVED
            for event in unique.values()
        ),
    )


def _duplicate_count(events: Sequence[GmailHistoryEvent]) -> int:
    return len(events) - len({event.event_id for event in events})


def _event_sort_key(event: GmailHistoryEvent) -> tuple[int, int, str]:
    try:
        history = int(event.history_id)
    except ValueError as exc:
        raise MessageProjectionMaterializationError(
            f"History id must be numeric: {event.history_id!r}"
        ) from exc
    return (history, event.event_ordinal, event.event_id)
