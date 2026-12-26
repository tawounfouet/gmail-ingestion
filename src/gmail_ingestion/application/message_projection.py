"""Application service for deterministic Gmail current-state materialization."""

from __future__ import annotations

import shutil
from bisect import bisect_right
from collections import defaultdict
from collections.abc import Iterator, Mapping, Sequence
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast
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
    ProjectionTableWriter,
    decode_rows,
    projection_tables_digest,
    thread_members,
    thread_participants,
)
from gmail_ingestion.persistence.projection_store import LocalProjectionStore
from gmail_ingestion.persistence.raw_message_writer import RawMessageWriter
from gmail_ingestion.persistence.table_spill import TableSpill, range_bounds
from gmail_ingestion.projection.indexed_message_reducer import IndexedMessageProjectionReducer
from gmail_ingestion.projection.message_delta import (
    MESSAGE_PROJECTION_TABLES,
    MessageProjectionResult,
    PreparedMessageDelta,
)
from gmail_ingestion.projection.message_reducer import MessageProjectionReducer
from gmail_ingestion.projection.models import ProjectionPlan, ProjectionStatus
from gmail_ingestion.projection.service import ProjectionFoundationService
from gmail_ingestion.projection.thread_reducer import projection_time, recompute_threads

# Messages, or threads, decoded at the same time while projecting.
DEFAULT_RANGE_SIZE = 1000


class MessageProjectionMaterializationError(RuntimeError):
    """Raised when persisted message deltas cannot produce a safe current-state projection."""


@dataclass(frozen=True, slots=True)
class _BuiltProjection:
    directory: Path
    row_counts: Mapping[str, int]
    logical_digest: str
    duplicate_events_ignored: int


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
        range_size: int = DEFAULT_RANGE_SIZE,
    ) -> None:
        self.range_size = range_size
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
            digest = self._candidate_digest(plan)
            if candidate.state.logical_digest != digest:
                raise MessageProjectionMaterializationError(
                    "READY projection candidate data does not match persisted logical digest"
                )
            return _result(
                plan,
                events,
                self._candidate_row_counts(plan),
                digest,
                duplicate_events_ignored=_duplicate_count(events),
            )
        else:
            raise MessageProjectionMaterializationError(
                f"Projection candidate is not materializable from {candidate.state.status.value}"
            )

        try:
            with self._staging(plan) as staging:
                built = self._build(
                    plan,
                    events,
                    staging,
                    predecessor=self._extended_projection(plan),
                    start_history_id=plan.input_checkpoint_history_id,
                )
                self.dataset_store.publish_candidate(
                    plan.account_id,
                    plan.projection_id,
                    built.directory,
                    built.row_counts,
                    logical_digest=built.logical_digest,
                )
        except (ProjectionDatasetError, MessageProjectionMaterializationError, ValueError) as exc:
            self._best_effort_fail(plan, str(exc))
            raise MessageProjectionMaterializationError(str(exc)) from exc

        self.foundation.validate_candidate(
            plan.account_id,
            plan.projection_id,
            logical_digest=built.logical_digest,
        )
        return _result(
            plan,
            events,
            built.row_counts,
            built.logical_digest,
            duplicate_events_ignored=built.duplicate_events_ignored,
        )

    @contextmanager
    def _staging(self, plan: ProjectionPlan) -> Iterator[Path]:
        """Give a private work directory, clearing what a killed process left there."""
        path = (
            self.projection_store.candidate_data_dir(plan.account_id, plan.projection_id)
            / "staging"
        )
        shutil.rmtree(path, ignore_errors=True)
        path.mkdir(mode=0o700)
        try:
            yield path
        finally:
            shutil.rmtree(path, ignore_errors=True)

    def _build(
        self,
        plan: ProjectionPlan,
        events: Sequence[GmailHistoryEvent],
        staging: Path,
        *,
        predecessor: str | None,
        start_history_id: str,
    ) -> _BuiltProjection:
        """Apply events to a published projection, or to the baseline, one range at a time.

        Messages are independent of each other, so each range of message IDs is reduced alone
        and only its rows are held in memory. Threads span ranges: what they need from their
        messages is set aside, then aggregated by range of thread IDs.
        """

        def source(name: str, columns: Sequence[str] | None = None) -> Iterator[Any]:
            if predecessor is None:
                return self.baseline_reader.iter_tables(
                    plan.baseline_run_id, name, columns=columns
                )
            return self.dataset_store.iter_version_tables(
                plan.account_id, predecessor, name, columns=columns
            )

        account = self.baseline_reader.read_account(plan.baseline_run_id, plan.account_id)
        reducer = self._reducer_for(plan)
        message_ids = {event.message_id for event in events}
        thread_ids = {event.thread_id for event in events if event.thread_id}
        for table in source("messages", ("message_id", "thread_id")):
            message_ids.update(filter(None, table.column("message_id").to_pylist()))
            thread_ids.update(filter(None, table.column("thread_id").to_pylist()))
        message_bounds = range_bounds(message_ids, self.range_size)
        thread_bounds = range_bounds(thread_ids, self.range_size)
        del message_ids, thread_ids

        events_by_range: dict[int, list[GmailHistoryEvent]] = defaultdict(list)
        for event in events:
            events_by_range[bisect_right(message_bounds, event.message_id)].append(event)
        thread_events: dict[int, list[GmailHistoryEvent]] = defaultdict(list)
        for event in events:
            if event.thread_id:
                thread_events[bisect_right(thread_bounds, event.thread_id)].append(event)

        projected_at = projection_time((), [event.observed_at for event in events])
        duplicates = 0
        directory = staging / "normalized"
        with ExitStack() as stack:
            spills: dict[str, TableSpill] = {}
            for name in MESSAGE_PROJECTION_TABLES:
                spills[name] = stack.enter_context(
                    TableSpill(staging / name, "message_id", message_bounds)
                )
                for table in source(name):
                    spills[name].add(table)
            members, participants, previous = (
                stack.enter_context(TableSpill(staging / name, "thread_id", thread_bounds))
                for name in ("thread_members", "thread_participants", "previous_threads")
            )
            if predecessor is not None:
                for table in source("threads"):
                    previous.add(table)
            writer = stack.enter_context(ProjectionTableWriter(plan.account_id, directory))

            for index in range(len(message_bounds) + 1):
                prepared = self._prepare_deltas(
                    plan,
                    account,
                    events_by_range.get(index, ()),
                    start_history_id=start_history_id,
                )
                rows, ignored = reducer.reduce(
                    {name: decode_rows(spill.read(index)) for name, spill in spills.items()},
                    prepared,
                )
                duplicates += ignored
                writer.write(rows)
                if rows["messages"]:
                    projected_at = max(projected_at, projection_time(rows["messages"], ()))
                members.add(thread_members(rows["messages"]))
                participants.add(
                    thread_participants(rows["messages"], rows["message_recipients"])
                )

            for index in range(len(thread_bounds) + 1):
                writer.write(
                    {
                        "threads": recompute_threads(
                            plan.account_id,
                            decode_rows(members.read(index)),
                            decode_rows(participants.read(index)),
                            thread_events.get(index, ()),
                            previous_threads=decode_rows(previous.read(index)),
                            projected_at=projected_at,
                        )
                    }
                )
        return _BuiltProjection(
            directory=directory,
            row_counts=writer.row_counts,
            logical_digest=projection_tables_digest(directory),
            duplicate_events_ignored=duplicates,
        )

    def _candidate_digest(self, plan: ProjectionPlan) -> str:
        return projection_tables_digest(
            self.dataset_store.candidate_tables_dir(plan.account_id, plan.projection_id)
        )

    def _candidate_row_counts(self, plan: ProjectionPlan) -> Mapping[str, int]:
        manifest = self.dataset_store.read_candidate_manifest(plan.account_id, plan.projection_id)
        return cast(Mapping[str, int], (manifest or {}).get("row_counts", {}))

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
        digest = self._candidate_digest(plan)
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
            self._candidate_row_counts(plan),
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
        with self._staging(plan) as staging:
            return self._build(
                plan,
                events,
                staging,
                predecessor=None,
                start_history_id=start_history_id,
            ).logical_digest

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
    row_counts: Mapping[str, int],
    digest: str,
    *,
    duplicate_events_ignored: int,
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
        row_counts=dict(row_counts),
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
