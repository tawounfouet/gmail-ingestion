"""Persistence adapters for normalized baselines and message projection candidates."""

from __future__ import annotations

import hashlib
import importlib
import json
import os
import uuid
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC
from pathlib import Path
from types import TracebackType
from typing import Any, Self, cast
from uuid import UUID

from pyingestkit.artifacts.base import ArtifactStore
from pyingestkit.core.exceptions import StorageError

from gmail_ingestion.domain import GmailAccount
from gmail_ingestion.projection.digest import streamed_projection_digest
from gmail_ingestion.projection.message_delta import (
    CURRENT_PROJECTION_TABLES,
    MESSAGE_PROJECTION_TABLES,
    PROJECTION_REDUCER_VERSION,
)
from gmail_ingestion.schemas import NORMALIZED_SCHEMA_VERSION, TABLE_CONTRACTS, TABLE_SORT_KEYS

from .projection_store import LocalProjectionStore, ProjectionStoreError

_ROWS_PER_CHUNK = 16384


class ProjectionDatasetError(RuntimeError):
    """Raised when baseline or projected normalized data cannot be persisted safely."""


@dataclass(frozen=True, slots=True)
class ProjectionBaseline:
    """Normalized baseline rows required for message-level projection."""

    account: GmailAccount
    tables: Mapping[str, Sequence[Mapping[str, Any]]]


@dataclass(frozen=True, slots=True)
class ProjectionDatasetWriteResult:
    """Physical evidence produced for one candidate message projection."""

    table_paths: Mapping[str, Path]
    manifest_path: Path
    row_counts: Mapping[str, int]


class NormalizedBaselineReader:
    """Read the stable normalized v1 baseline through the ArtifactStore abstraction."""

    def __init__(
        self,
        store: ArtifactStore,
        *,
        job_id: str = "gmail.normalized",
        projection_baseline_job_id: str = "gmail.projection_baseline",
    ) -> None:
        self.store = store
        self.job_id = job_id
        self.projection_baseline_job_id = projection_baseline_job_id

    def read_account(self, run_id: UUID, account_id: str) -> GmailAccount:
        """Read only the accounts table, avoiding all message-level Parquet files."""
        accounts = self._read_table(run_id, "accounts")
        matching = [row for row in accounts if row.get("account_id") == account_id]
        if len(matching) != 1:
            raise ProjectionDatasetError(
                f"Expected exactly one baseline account row for {account_id}, found {len(matching)}"
            )
        account_row = matching[0]
        account = GmailAccount(
            account_id=account_id,
            email_address=_required_string(account_row, "email_address"),
            messages_total=_optional_int(account_row.get("messages_total")),
            threads_total=_optional_int(account_row.get("threads_total")),
            history_id=_optional_string(account_row.get("history_id")),
        )
        return account

    def read(self, run_id: UUID, account_id: str) -> ProjectionBaseline:
        """Load the baseline account plus message projection tables from Parquet."""
        account = self.read_account(run_id, account_id)
        tables = {
            name: self._read_table(run_id, name)
            for name in MESSAGE_PROJECTION_TABLES
        }
        return ProjectionBaseline(account=account, tables=tables)

    def _read_table(self, run_id: UUID, table_name: str) -> list[dict[str, Any]]:
        return [
            row for table in self.iter_tables(run_id, table_name) for row in decode_rows(table)
        ]

    def iter_tables(
        self,
        run_id: UUID,
        table_name: str,
        *,
        columns: Sequence[str] | None = None,
    ) -> Iterator[Any]:
        """Yield a baseline table as Arrow chunks, whichever layout it was written with."""
        primary_path = f"candidate/normalized/{table_name}.parquet"
        fallback_path = f"normalized/{table_name}.parquet"
        try:
            raw = self.store.read_bytes(
                self.store.uri_for(self.job_id, run_id, primary_path)
            )
        except StorageError:
            try:
                raw = self.store.read_bytes(
                    self.store.uri_for(
                        self.projection_baseline_job_id,
                        run_id,
                        fallback_path,
                    )
                )
            except StorageError:
                yield from self._iter_segments(
                    run_id, table_name, max_rows_per_batch=_ROWS_PER_CHUNK, columns=columns
                )
                return
        pa = importlib.import_module("pyarrow")
        yield from _iter_parquet(pa.BufferReader(raw), columns)

    def iter_verified_segmented_table(
        self,
        run_id: UUID,
        table_name: str,
        *,
        max_rows_per_batch: int = 2048,
    ) -> Iterator[list[dict[str, Any]]]:
        """Yield bounded decoded batches from a verified segmented baseline.

        Each segment is SHA-256 checked against immutable evidence before its
        first batch is returned, and row counts are checked as the iterator
        advances. Consumers MUST exhaust this iterator and check completion
        before committing an output artifact. This method never collects the
        entire baseline table in a single Python list.
        """
        for table in self._iter_segments(
            run_id, table_name, max_rows_per_batch=max_rows_per_batch
        ):
            yield decode_rows(table)

    def _iter_segments(
        self,
        run_id: UUID,
        table_name: str,
        *,
        max_rows_per_batch: int,
        columns: Sequence[str] | None = None,
    ) -> Iterator[Any]:
        if table_name not in TABLE_CONTRACTS:
            raise ProjectionDatasetError("Unknown normalized baseline table")
        if not isinstance(max_rows_per_batch, int) or isinstance(
            max_rows_per_batch, bool
        ) or not 1 <= max_rows_per_batch <= 65536:
            raise ProjectionDatasetError("Invalid baseline batch row limit")

        try:
            manifest_raw = self.store.read_bytes(
                self.store.uri_for(
                    self.projection_baseline_job_id, run_id, "baseline_manifest.json"
                )
            )
        except StorageError as exc:
            raise ProjectionDatasetError(
                "Missing qualified segmented baseline manifest"
            ) from exc
        try:
            manifest = json.loads(manifest_raw)
        except (TypeError, ValueError) as exc:
            raise ProjectionDatasetError("Projection baseline manifest is invalid") from exc
        if (
            not isinstance(manifest, dict)
            or manifest.get("layout") != "segmented-parquet-v1"
            or manifest.get("status") != "COMPLETED"
            or manifest.get("source_snapshot_run_id") != str(run_id)
        ):
            raise ProjectionDatasetError("Segmented projection baseline is not completed")
        total = manifest.get("segment_count")
        batch_size = manifest.get("batch_size")
        total_messages = manifest.get("total_messages")
        if (
            not isinstance(total, int) or isinstance(total, bool) or total < 1
            or not isinstance(batch_size, int) or isinstance(batch_size, bool) or batch_size < 1
            or not isinstance(total_messages, int) or isinstance(total_messages, bool)
            or total_messages < 1
            or total != (total_messages + batch_size - 1) // batch_size
        ):
            raise ProjectionDatasetError("Segmented baseline frontier metadata is invalid")

        pa = importlib.import_module("pyarrow")
        rows_read = 0
        for index in range(total):
            prefix = f"segments/{index:08d}"
            try:
                evidence = json.loads(
                    self.store.read_bytes(
                        self.store.uri_for(
                            self.projection_baseline_job_id,
                            run_id,
                            f"{prefix}/segment.json",
                        )
                    )
                )
                raw = self.store.read_bytes(
                    self.store.uri_for(
                        self.projection_baseline_job_id,
                        run_id,
                        f"{prefix}/{table_name}.parquet",
                    )
                )
            except (StorageError, TypeError, ValueError) as exc:
                raise ProjectionDatasetError(
                    f"Segmented baseline is missing committed segment {index}"
                ) from exc
            if (
                not isinstance(evidence, dict)
                or evidence.get("layout") != "segmented-parquet-v1"
                or evidence.get("source_snapshot_run_id") != str(run_id)
                or evidence.get("segment_index") != index
                or evidence.get("start") != index * batch_size
                or evidence.get("stop") != min((index + 1) * batch_size, total_messages)
                or not isinstance(evidence.get("sha256"), dict)
                or evidence["sha256"].get(table_name) != hashlib.sha256(raw).hexdigest()
                or not isinstance(evidence.get("row_counts"), dict)
            ):
                raise ProjectionDatasetError(
                    f"Segmented baseline digest/frontier mismatch for segment {index}"
                )

            observed_segment_rows = 0
            for table in _iter_parquet(
                pa.BufferReader(raw), columns, batch_size=max_rows_per_batch
            ):
                observed_segment_rows += table.num_rows
                rows_read += table.num_rows
                yield table

            if observed_segment_rows != evidence["row_counts"].get(table_name):
                raise ProjectionDatasetError(
                    f"Segmented baseline row count mismatch for segment {index}"
                )

        if rows_read != manifest.get("row_counts", {}).get(table_name):
            raise ProjectionDatasetError(
                f"Segmented baseline total row count mismatch for {table_name}"
            )


class LocalProjectionDatasetStore:
    """Write/read deterministic message projection Parquet under LocalProjectionStore."""

    def __init__(self, projection_store: LocalProjectionStore) -> None:
        self.projection_store = projection_store

    def write_candidate(
        self,
        account_id: str,
        projection_id: str,
        tables: Mapping[str, Sequence[Mapping[str, Any]]],
        *,
        logical_digest: str,
        table_names: Sequence[str] = MESSAGE_PROJECTION_TABLES,
    ) -> ProjectionDatasetWriteResult:
        """Persist a complete candidate message projection before control-plane validation."""
        normalized = _validate_projection_tables(
            account_id,
            tables,
            table_names=table_names,
        )
        root = self.projection_store.candidate_data_dir(account_id, projection_id)
        normalized_dir = root / "normalized"
        normalized_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        paths: dict[str, Path] = {}
        pa = importlib.import_module("pyarrow")
        pq = importlib.import_module("pyarrow.parquet")

        for name in table_names:
            rows = normalized[name]
            table = pa.Table.from_pylist(rows, schema=_arrow_schema(name))
            path = normalized_dir / f"{name}.parquet"
            temp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
            try:
                pq.write_table(table, temp)
                os.replace(temp, path)
                try:
                    path.chmod(0o600)
                except OSError:
                    pass
            finally:
                temp.unlink(missing_ok=True)
            paths[name] = path

        row_counts = {name: len(normalized[name]) for name in table_names}
        manifest_path = self._write_manifest(
            account_id,
            projection_id,
            row_counts,
            logical_digest=logical_digest,
        )
        return ProjectionDatasetWriteResult(
            table_paths=paths,
            manifest_path=manifest_path,
            row_counts=row_counts,
        )

    def publish_candidate(
        self,
        account_id: str,
        projection_id: str,
        built: Path,
        row_counts: Mapping[str, int],
        *,
        logical_digest: str,
    ) -> None:
        """Move tables built by ``ProjectionTableWriter`` into place, manifest last."""
        root = self.projection_store.candidate_data_dir(account_id, projection_id)
        normalized_dir = root / "normalized"
        normalized_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        for name in row_counts:
            os.replace(built / f"{name}.parquet", normalized_dir / f"{name}.parquet")
        self._write_manifest(account_id, projection_id, row_counts, logical_digest=logical_digest)

    def _write_manifest(
        self,
        account_id: str,
        projection_id: str,
        row_counts: Mapping[str, int],
        *,
        logical_digest: str,
    ) -> Path:
        manifest = {
            "projection_schema_version": "1",
            "normalized_schema_version": NORMALIZED_SCHEMA_VERSION,
            "account_id": account_id,
            "projection_id": projection_id,
            "reducer_version": PROJECTION_REDUCER_VERSION,
            "tables": list(row_counts),
            "row_counts": dict(row_counts),
            "logical_digest": logical_digest,
            "status": "CANDIDATE",
        }
        path = (
            self.projection_store.candidate_data_dir(account_id, projection_id)
            / "projection-data.json"
        )
        _write_atomic_json(path, manifest)
        return path

    def candidate_tables_dir(self, account_id: str, projection_id: str) -> Path:
        """Where the Parquet tables of a candidate live."""
        return self.projection_store.candidate_data_dir(account_id, projection_id) / "normalized"

    def iter_version_tables(
        self,
        account_id: str,
        projection_id: str,
        table_name: str,
        *,
        columns: Sequence[str] | None = None,
    ) -> Iterator[Any]:
        """Yield one table of a promoted projection as Arrow chunks."""
        root = self.projection_store.version_data_dir(account_id, projection_id)
        yield from _iter_parquet(_table_path(root / "normalized", table_name), columns)

    def read_candidate(
        self,
        account_id: str,
        projection_id: str,
        *,
        table_names: Sequence[str] = MESSAGE_PROJECTION_TABLES,
    ) -> dict[str, list[dict[str, Any]]]:
        """Reload candidate projection rows."""
        root = self.projection_store.candidate_data_dir(account_id, projection_id)
        return _read_projection_tables(root, table_names)

    def read_candidate_manifest(
        self,
        account_id: str,
        projection_id: str,
    ) -> Mapping[str, Any] | None:
        """Read complete candidate data evidence when present."""
        if not self.projection_store.candidate_data_exists(account_id, projection_id):
            return None
        return _read_data_manifest(
            self.projection_store.candidate_data_dir(account_id, projection_id)
        )

    def is_current_reducer_version(self, account_id: str, projection_id: str) -> bool:
        """Whether a promoted version was computed with today's normalization rules."""
        try:
            manifest = _read_data_manifest(
                self.projection_store.version_data_dir(account_id, projection_id)
            )
        except (ProjectionDatasetError, ProjectionStoreError):
            return False
        return manifest.get("reducer_version") == PROJECTION_REDUCER_VERSION

    def read_version(
        self,
        account_id: str,
        projection_id: str,
        *,
        table_names: Sequence[str] = MESSAGE_PROJECTION_TABLES,
    ) -> dict[str, list[dict[str, Any]]]:
        """Reload immutable promoted projection rows."""
        root = self.projection_store.version_data_dir(account_id, projection_id)
        return _read_projection_tables(root, table_names)


class ProjectionTableWriter:
    """Write projected tables range by range, in canonical order."""

    def __init__(self, account_id: str, directory: Path) -> None:
        directory.mkdir(parents=True, mode=0o700)
        self.account_id = account_id
        self.directory = directory
        self.row_counts = dict.fromkeys(CURRENT_PROJECTION_TABLES, 0)
        self._writers: dict[str, Any] = {}

    def __enter__(self) -> Self:
        pq = importlib.import_module("pyarrow.parquet")
        for name in self.row_counts:
            path = self.directory / f"{name}.parquet"
            path.touch(mode=0o600)
            self._writers[name] = pq.ParquetWriter(path, _arrow_schema(name))
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        for writer in self._writers.values():
            writer.close()

    def write(self, tables: Mapping[str, Sequence[Mapping[str, Any]]]) -> None:
        """Validate and append the complete rows of one range of messages, or of threads."""
        pa = importlib.import_module("pyarrow")
        validated = _validate_projection_tables(
            self.account_id, tables, table_names=tuple(tables)
        )
        for name, rows in validated.items():
            if rows:
                self._writers[name].write_table(
                    pa.Table.from_pylist(rows, schema=_arrow_schema(name))
                )
                self.row_counts[name] += len(rows)


def thread_members(messages: Sequence[Mapping[str, Any]]) -> Any:
    """Keep what thread aggregation needs from messages, as an Arrow table."""
    return _select(
        "messages",
        messages,
        (
            "account_id",
            "message_id",
            "thread_id",
            "history_id",
            "internal_date",
            "snippet",
            "has_attachments",
        ),
    )


def thread_participants(
    messages: Sequence[Mapping[str, Any]],
    recipients: Sequence[Mapping[str, Any]],
) -> Any:
    """Keep recipient addresses with the thread of their message, as an Arrow table."""
    pa = importlib.import_module("pyarrow")
    threads = {row["message_id"]: row["thread_id"] for row in messages}
    table = _select(
        "message_recipients", recipients, ("account_id", "message_id", "email_address")
    )
    return table.append_column(
        "thread_id", pa.array([threads[row["message_id"]] for row in recipients], pa.string())
    )


def _select(name: str, rows: Sequence[Mapping[str, Any]], columns: Sequence[str]) -> Any:
    pa = importlib.import_module("pyarrow")
    schema = _arrow_schema(name)
    return pa.table(
        {
            column: pa.array([row.get(column) for row in rows], schema.field(column).type)
            for column in columns
        }
    )


def projection_tables_digest(directory: Path) -> str:
    """Compute the logical digest of Current tables from their files, chunk by chunk."""
    return streamed_projection_digest(
        lambda name: (
            row
            for table in _iter_parquet(_table_path(directory, name), batch_size=2048)
            for row in decode_rows(table)
        ),
        table_names=CURRENT_PROJECTION_TABLES,
    )


def _iter_parquet(
    source: Any,
    columns: Sequence[str] | None = None,
    *,
    batch_size: int = _ROWS_PER_CHUNK,
) -> Iterator[Any]:
    pa = importlib.import_module("pyarrow")
    pq = importlib.import_module("pyarrow.parquet")
    with pq.ParquetFile(source) as parquet:
        for batch in parquet.iter_batches(
            batch_size=batch_size, columns=None if columns is None else list(columns)
        ):
            if batch.num_rows:
                yield pa.Table.from_batches([batch])


def _table_path(directory: Path, name: str) -> Path:
    path = directory / f"{name}.parquet"
    if not path.is_file():
        raise ProjectionDatasetError(f"Missing projected table {name!r}")
    return path


def _arrow_schema(name: str) -> Any:
    pa = importlib.import_module("pyarrow")
    return pa.schema(
        [
            pa.field(field.name, _arrow_type(pa, field.type), nullable=field.nullable)
            for field in TABLE_CONTRACTS[name].fields
        ]
    )


def _read_data_manifest(root: Path) -> Mapping[str, Any]:
    try:
        payload = json.loads((root / "projection-data.json").read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ProjectionDatasetError("projection-data manifest is invalid") from exc
    if not isinstance(payload, dict):
        raise ProjectionDatasetError("projection-data manifest must be an object")
    return cast(Mapping[str, Any], payload)


def _read_projection_tables(
    root: Path,
    table_names: Sequence[str],
) -> dict[str, list[dict[str, Any]]]:
    pa = importlib.import_module("pyarrow")
    pq = importlib.import_module("pyarrow.parquet")
    result: dict[str, list[dict[str, Any]]] = {}
    for name in table_names:
        path = _table_path(root / "normalized", name)
        result[name] = decode_rows(pq.read_table(pa.BufferReader(path.read_bytes())))
    return result


def decode_rows(table: Any | None) -> list[dict[str, Any]]:
    """Convert an Arrow table to rows, faster than ``to_pylist`` on UTC timestamps.

    Without pytz installed, pyarrow retries importing it for every single timestamp, which
    took most of the projection time.
    """
    if table is None:
        return []
    pa = importlib.import_module("pyarrow")
    names = table.column_names
    columns = []
    for field in table.schema:
        column = table.column(field.name)
        if pa.types.is_timestamp(field.type) and field.type.tz == "UTC":
            naive = column.cast(pa.timestamp(field.type.unit)).to_pylist()
            columns.append(
                [None if value is None else value.replace(tzinfo=UTC) for value in naive]
            )
        else:
            columns.append(column.to_pylist())
    return [dict(zip(names, values, strict=True)) for values in zip(*columns, strict=True)]


def _validate_projection_tables(
    account_id: str,
    tables: Mapping[str, Sequence[Mapping[str, Any]]],
    *,
    table_names: Sequence[str],
) -> dict[str, list[dict[str, Any]]]:
    normalized: dict[str, list[dict[str, Any]]] = {}
    message_ids: set[str] = set()

    for name in table_names:
        rows = [dict(row) for row in tables.get(name, ())]
        for row in rows:
            if row.get("account_id") != account_id:
                raise ProjectionDatasetError(
                    f"{name} contains a row for another account"
                )
        rows.sort(
            key=lambda row: tuple(
                _sortable(row.get(field)) for field in TABLE_SORT_KEYS[name]
            )
        )
        _validate_primary_keys(name, rows)
        normalized[name] = rows
        if name == "messages":
            message_ids = {
                _required_string(row, "message_id")
                for row in rows
            }

    for name in table_names:
        if name in {"messages", "threads"}:
            continue
        for row in normalized[name]:
            message_id = _required_string(row, "message_id")
            if message_id not in message_ids:
                raise ProjectionDatasetError(
                    f"{name} contains child row for missing message {message_id!r}"
                )

    if "threads" in normalized:
        thread_ids = {
            _required_string(row, "thread_id")
            for row in normalized["threads"]
        }
        for row in normalized.get("messages", ()):
            thread_id = _required_string(row, "thread_id")
            if thread_id not in thread_ids:
                raise ProjectionDatasetError(
                    f"messages contains row for missing thread {thread_id!r}"
                )
    return normalized


def _validate_primary_keys(name: str, rows: Sequence[Mapping[str, Any]]) -> None:
    contract = TABLE_CONTRACTS[name]
    seen: set[tuple[str, ...]] = set()
    for row in rows:
        key = tuple(_sortable(row.get(field)) for field in contract.primary_key)
        if key in seen:
            raise ProjectionDatasetError(f"{name} contains duplicate logical key {key!r}")
        seen.add(key)


def _write_atomic_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    temp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump(dict(payload), handle, indent=2, sort_keys=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp, path)
    finally:
        if temp.exists():
            temp.unlink()


def _required_string(payload: Mapping[str, Any], key: str) -> str:
    value = payload.get(key)
    if not isinstance(value, str) or not value:
        raise ProjectionDatasetError(f"{key} must be a non-empty string")
    return value


def _optional_string(value: Any) -> str | None:
    return value if isinstance(value, str) and value else None


def _optional_int(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise ProjectionDatasetError("integer field cannot be boolean")
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise ProjectionDatasetError("integer field is invalid") from exc


def _sortable(value: Any) -> str:
    if value is None:
        return ""
    isoformat = getattr(value, "isoformat", None)
    if callable(isoformat):
        rendered = isoformat()
        if isinstance(rendered, str):
            return rendered
    return str(value)


def _arrow_type(pa: Any, type_name: str) -> Any:
    mapping = {
        "string": pa.string,
        "int32": pa.int32,
        "int64": pa.int64,
        "boolean": pa.bool_,
    }
    if type_name == "timestamp[us, UTC]":
        return pa.timestamp("us", tz="UTC")
    try:
        return mapping[type_name]()
    except KeyError as exc:
        raise ProjectionStoreError(
            f"Unsupported normalized field type {type_name!r}"
        ) from exc
