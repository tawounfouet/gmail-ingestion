"""Local artifact store with atomic RAW publication and owner-only permissions."""

from __future__ import annotations

import json
import os
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

from pyingestkit.artifacts.base import ArtifactStore
from pyingestkit.artifacts.filesystem import LocalArtifactStore
from pyingestkit.artifacts.naming import safe_component
from pyingestkit.artifacts.raw import RawArtifact
from pyingestkit.core.exceptions import StorageError
from pyingestkit.provenance.hashing import sha256_bytes


class PrivateArtifactStore(LocalArtifactStore):
    """Store mailbox content so that other local users and crashes cannot corrupt it.

    A RAW file appears under its final name only once completely written and flushed, and
    it is still create-once. Files are readable by their owner only.
    """

    def prepare_run(self, job_id: str, run_id: UUID) -> Path:
        self._protect_runs_directory()
        return super().prepare_run(job_id, run_id)

    def path_for(self, job_id: str, run_id: UUID, relative_path: str) -> Path:
        self._protect_runs_directory()
        return super().path_for(job_id, run_id, relative_path)

    def write_raw(
        self,
        job_id: str,
        run_id: UUID,
        *,
        name: str,
        data: bytes,
        source_uri: str,
        content_type: str | None = None,
        resolved_url: str | None = None,
        status_code: int | None = None,
        etag: str | None = None,
        last_modified: str | None = None,
    ) -> RawArtifact:
        self.prepare_run(job_id, run_id)
        relative_path = f"raw/{safe_component(name)}"
        path = self.path_for(job_id, run_id, relative_path)
        temp = _write_temporary(path, data, durable=True)
        try:
            _publish_once(temp, path)
        except FileExistsError as exc:
            raise StorageError(
                f"RAW artifacts are immutable: refusing to overwrite existing path {path}"
            ) from exc
        finally:
            temp.unlink(missing_ok=True)
        return RawArtifact(
            artifact_id=str(uuid.uuid4()),
            source_uri=source_uri,
            retrieved_at=datetime.now(UTC),
            content_type=content_type,
            size_bytes=len(data),
            sha256=sha256_bytes(data),
            path=str(path),
            resolved_url=resolved_url,
            status_code=status_code,
            etag=etag,
            last_modified=last_modified,
            storage_uri=str(self.uri_for(job_id, run_id, relative_path)),
        )

    def write_json(self, job_id: str, run_id: UUID, relative_path: str, payload: Any) -> Path:
        path = self.path_for(job_id, run_id, relative_path)
        data = json.dumps(payload, indent=2, sort_keys=True, default=str).encode("utf-8")
        temp = _write_temporary(path, data, durable=False)
        try:
            os.replace(temp, path)
        finally:
            temp.unlink(missing_ok=True)
        return path

    def _protect_runs_directory(self) -> None:
        runs = self.root / "runs"
        runs.mkdir(parents=True, exist_ok=True, mode=0o700)
        try:
            runs.chmod(0o700)
        except OSError:
            pass


def quarantine_unreadable(
    store: ArtifactStore, job_id: str, run_id: UUID, relative_path: str
) -> bool:
    """Set aside a file truncated by an earlier crash so that it can be fetched again.

    The damaged bytes are kept next to the run for inspection. Remote stores publish objects
    atomically, so only local files are handled; the caller decides what is unreadable.
    """
    if not isinstance(store, LocalArtifactStore):
        return False
    path = store.path_for(job_id, run_id, relative_path)
    if not path.is_file():
        return False
    target = store.path_for(
        job_id, run_id, f"quarantine/{path.name}.corrupt-{uuid.uuid4().hex[:8]}"
    )
    os.replace(path, target)
    return True


def _write_temporary(path: Path, data: bytes, *, durable: bool) -> Path:
    temp = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(data)
            handle.flush()
            if durable:
                os.fsync(handle.fileno())
    except BaseException:
        temp.unlink(missing_ok=True)
        raise
    return temp


def _publish_once(temp: Path, path: Path) -> None:
    """Give the complete file its final name, failing when that name is already taken."""
    try:
        os.link(temp, path)
    except FileExistsError:
        raise
    except OSError:
        # Filesystem without hard links (exFAT, some network shares).
        if path.exists():
            raise FileExistsError(path) from None
        os.replace(temp, path)
