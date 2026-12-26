"""Projection holds one range of messages in memory, whatever the mailbox size."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
from fake_mailbox import FakeMailbox, Workspace, added, labels_changed, message

from gmail_ingestion.application import message_projection
from gmail_ingestion.persistence.projection_dataset_store import (
    LocalProjectionDatasetStore,
    ProjectionDatasetError,
    ProjectionTableWriter,
)
from gmail_ingestion.persistence.table_spill import TableSpill, range_bounds
from gmail_ingestion.projection import CURRENT_PROJECTION_TABLES
from gmail_ingestion.projection.digest import logical_projection_digest


def _project(root: Path, range_size: int) -> tuple[Workspace, Any]:
    # Threads t0 to t2 each have messages in several ranges.
    ws = Workspace(
        root, FakeMailbox([message(f"m{index:02d}", thread_id=f"t{index % 3}") for index in range(12)])
    )
    ws.range_size = range_size
    baseline = ws.baseline()
    ws.mailbox.stored["m99"] = message("m99", thread_id="t1", history_id="110")
    ws.mailbox.history_records = [added(110, "m99"), labels_changed(111, "m03", add=["X"])]
    ws.mailbox.history_id = "120"
    return ws, ws.project(baseline, ws.incremental().run_id)


@pytest.mark.parametrize("range_size", [1, 5, 1000])
def test_result_does_not_depend_on_the_range_size(tmp_path: Path, range_size: int) -> None:
    ws, result = _project(tmp_path, range_size)

    tables = LocalProjectionDatasetStore(ws.projections).read_version(
        result.account_id, result.projection_id, table_names=CURRENT_PROJECTION_TABLES
    )
    threads = {row["thread_id"]: row["message_count"] for row in tables["threads"]}
    assert sum(threads.values()) == len(tables["messages"]) == 13
    assert len({row["updated_at"] for row in tables["threads"]}) == 1
    assert [row["message_id"] for row in tables["messages"]] == sorted(ws.mailbox.stored)
    # The streamed digest equals the reference computed on whole tables.
    assert result.logical_digest == logical_projection_digest(
        tables, table_names=CURRENT_PROJECTION_TABLES
    )
    assert not list((tmp_path / "control").rglob("staging"))


def test_never_decodes_more_than_one_range(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[int] = []
    original = message_projection.decode_rows

    def spy(table: Any) -> list[dict[str, Any]]:
        rows = original(table)
        seen.append(len({row["message_id"] for row in rows if "message_id" in row}))
        return rows

    monkeypatch.setattr(message_projection, "decode_rows", spy)
    ws, result = _project(tmp_path, 1)

    assert len(ws.current(result)) == 13
    # Threads are aggregated whole: the largest one here has five messages.
    assert max(seen) <= 5


def test_leftovers_of_a_killed_projection_are_cleared(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws = Workspace(tmp_path, FakeMailbox([message("m1")]))
    baseline = ws.baseline()

    def killed(*_: object) -> str:
        raise KeyboardInterrupt

    with monkeypatch.context() as patched:
        patched.setattr(message_projection, "projection_tables_digest", killed)
        patched.setattr(message_projection.shutil, "rmtree", lambda *_, **__: None)
        with pytest.raises(KeyboardInterrupt):
            ws.project(baseline)
    assert list((tmp_path / "control").rglob("staging"))

    assert ws.current_ids(ws.project(baseline)) == ["m1"]
    assert not list((tmp_path / "control").rglob("staging"))


def test_spill_groups_rows_by_range_and_keeps_their_order(tmp_path: Path) -> None:
    bounds = range_bounds(["a", "b", "c", "d", "e"], 2)
    assert bounds == ["c", "e"]
    with TableSpill(tmp_path / "spill", "key", bounds) as spill:
        spill.add(pa.table({"key": ["e", "a", "d", "a"], "n": [0, 1, 2, 3]}))
        spill.add(pa.table({"key": ["b", "zz"], "n": [4, 5]}))
        ranges = [spill.read(index).to_pydict() for index in range(3)]
        assert spill.read(3) is None
        with pytest.raises(ValueError, match="key must be"):
            spill.add(pa.table({"key": pa.array([None], pa.string()), "n": [6]}))

    assert ranges == [
        {"key": ["a", "a", "b"], "n": [1, 3, 4]},
        {"key": ["d"], "n": [2]},
        {"key": ["e", "zz"], "n": [0, 5]},
    ]
    assert (tmp_path / "spill").stat().st_mode & 0o077 == 0


def test_writer_refuses_rows_of_a_missing_message(tmp_path: Path) -> None:
    with (
        ProjectionTableWriter("acct", tmp_path / "out") as writer,
        pytest.raises(ProjectionDatasetError, match="missing message"),
    ):
        writer.write(
            {"messages": [], "message_labels": [{"account_id": "acct", "message_id": "m1"}]}
        )
