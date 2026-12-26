"""End-to-end regressions for the defects reproduced by the 0.5.0rc8 audit."""

from __future__ import annotations

import json
import random
import stat
import threading
import time
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from fake_mailbox import (
    ACCOUNT_ID,
    FakeMailbox,
    Workspace,
    added,
    b64,
    deleted,
    labels_changed,
    message,
)

from gmail_ingestion.api import GmailApiError
from gmail_ingestion.application import FullResyncRequiredError
from gmail_ingestion.domain import GmailCheckpoint
from gmail_ingestion.normalization import analyze_message
from gmail_ingestion.persistence import (
    CheckpointConflictError,
    LocalCheckpointStore,
    RawHistoryWriter,
    RawMessageWriter,
)
from gmail_ingestion.persistence.projection_dataset_store import LocalProjectionDatasetStore
from gmail_ingestion.projection import CURRENT_PROJECTION_TABLES, ProjectionGapError
from gmail_ingestion.projection.digest import logical_projection_digest


def _permanent() -> GmailApiError:
    return GmailApiError("forbidden", status_code=403)


def _workspace(tmp_path: Path, *messages: dict[str, object]) -> Workspace:
    return Workspace(tmp_path, FakeMailbox(messages or [message("m1")]))


# --- Incremental synchronization -------------------------------------------------------


def _interrupted_then_new_run(ws: Workspace) -> UUID:
    ws.mailbox.stored["m2"] = message("m2", history_id="110")
    ws.mailbox.stored["m3"] = message("m3", history_id="111")
    ws.mailbox.history_records = [added(110, "m2"), added(111, "m3")]
    ws.mailbox.history_id = "120"
    ws.mailbox.failures["m3"] = [_permanent()]
    with pytest.raises(GmailApiError):
        ws.incremental()
    return ws.incremental().run_id


def test_new_run_after_interruption_carries_raw_of_replayed_events(tmp_path: Path) -> None:
    ws = _workspace(tmp_path)
    baseline = ws.baseline()

    run_id = _interrupted_then_new_run(ws)

    assert RawMessageWriter(ws.artifacts).exists(run_id, "m2")
    assert ws.mailbox.calls.count("m2") == 1
    assert ws.current_ids(ws.project(baseline, run_id)) == ["m1", "m2", "m3"]


def test_new_run_fetches_replayed_message_when_source_raw_is_gone(tmp_path: Path) -> None:
    ws = _workspace(tmp_path)
    baseline = ws.baseline()
    ws.mailbox.stored["m2"] = message("m2", history_id="110")
    ws.mailbox.stored["m3"] = message("m3", history_id="111")
    ws.mailbox.history_records = [added(110, "m2"), added(111, "m3")]
    ws.mailbox.history_id = "120"
    ws.mailbox.failures["m3"] = [_permanent()]
    with pytest.raises(GmailApiError):
        ws.incremental()
    next(ws.artifacts.root.rglob("message-m2-full.json")).unlink()

    run_id = ws.incremental().run_id

    assert ws.current_ids(ws.project(baseline, run_id)) == ["m1", "m2", "m3"]


def test_projection_reads_raw_of_older_runs_through_the_receipt(tmp_path: Path) -> None:
    ws = _workspace(tmp_path)
    baseline = ws.baseline()
    run_id = _interrupted_then_new_run(ws)
    # Runs written before 0.5.0rc9 left the RAW only in the interrupted source run.
    (ws.artifacts.run_root("gmail.messages", run_id) / "raw" / "message-m2-full.json").unlink()

    assert ws.current_ids(ws.project(baseline, run_id)) == ["m1", "m2", "m3"]


def test_transient_errors_are_retried_by_incremental_sync(tmp_path: Path) -> None:
    ws = _workspace(tmp_path)
    ws.baseline()
    ws.mailbox.stored["m2"] = message("m2", history_id="110")
    ws.mailbox.history_records = [added(110, "m2")]
    ws.mailbox.history_id = "120"
    ws.mailbox.failures["history"] = [GmailApiError("busy", status_code=503)]
    ws.mailbox.failures["m2"] = [GmailApiError("slow down", status_code=429)]

    result = ws.incremental()

    assert result.output_history_id == "120"
    assert result.messages_hydrated == 1
    assert len(ws.waits) == 2


def test_truncated_history_page_is_fetched_again(tmp_path: Path) -> None:
    ws = _workspace(tmp_path)
    ws.baseline()
    ws.mailbox.history_id = "120"
    run_id = uuid4()
    RawHistoryWriter(ws.artifacts).write_page(
        run_id, 0, {"history": []}, start_history_id="100", page_token=None
    )
    page = next(ws.artifacts.root.rglob("history-page-000000.json"))
    page.write_text('{"history": [', encoding="utf-8")

    result = ws.incremental(run_id=run_id)

    assert result.output_history_id == "120"
    assert list(page.parent.parent.rglob("*.corrupt-*"))


# --- Full snapshot ---------------------------------------------------------------------


def test_message_vanished_during_snapshot_does_not_block_the_baseline(tmp_path: Path) -> None:
    ws = _workspace(tmp_path)
    ws.mailbox.phantom_ids = ["gone"]

    result = ws.snapshot()

    assert result.manifest_status == "COMPLETED"
    assert (result.fetched_count, result.failed_count, result.unavailable_count) == (1, 0, 1)
    assert ws.mailbox.calls.count("gone") == 1
    ws.commit(result.run_id, result.history_start)
    ws.bootstrap(result.run_id)
    assert ws.current_ids(ws.project(result.run_id)) == ["m1"]


def test_permanent_error_is_not_retried(tmp_path: Path) -> None:
    ws = _workspace(tmp_path)
    ws.mailbox.failures["m1"] = [_permanent()] * 5

    result = ws.snapshot()

    assert result.failed_count == 1
    assert ws.mailbox.calls.count("m1") == 1
    assert ws.waits == []


def test_discovery_retries_transient_errors(tmp_path: Path) -> None:
    ws = _workspace(tmp_path)
    ws.mailbox.failures["profile"] = [GmailApiError("busy", status_code=503)]
    ws.mailbox.failures["list"] = [GmailApiError("busy", status_code=503)]

    assert ws.snapshot().manifest_status == "COMPLETED"


def test_automatic_resync_resumes_the_interrupted_snapshot(tmp_path: Path) -> None:
    ws = _workspace(tmp_path, message("m1"), message("m2"))
    ws.mailbox.failures["m2"] = [_permanent()]

    with pytest.raises(RuntimeError, match="did not complete cleanly"):
        ws.reliable()
    result = ws.reliable()

    assert result.recovered_with_full_snapshot
    assert ws.mailbox.calls.count("m1") == 1
    assert ws.mailbox.calls.count("m2") == 2


def test_automatic_resync_starts_afresh_after_a_completed_recovery(tmp_path: Path) -> None:
    ws = _workspace(tmp_path)
    first = ws.reliable()
    ws.mailbox.history_expired = True
    with pytest.raises(FullResyncRequiredError):
        ws.incremental()
    ws.mailbox.history_expired = False
    ws.mailbox.history_id = "500"

    second = ws.reliable()

    assert second.full_snapshot_run_id != first.full_snapshot_run_id
    assert second.bootstrap_history_id == "500"


def test_truncated_raw_message_is_fetched_again_on_resume(tmp_path: Path) -> None:
    ws = _workspace(tmp_path)
    run_id = uuid4()
    RawMessageWriter(ws.artifacts).write(run_id, "m1", ws.mailbox.stored["m1"])
    raw = next(ws.artifacts.root.rglob("message-m1-full.json"))
    raw.write_text('{"id": "m', encoding="utf-8")

    result = ws.snapshot(run_id=run_id)

    assert result.manifest_status == "COMPLETED"
    assert RawMessageWriter(ws.artifacts).read(run_id, "m1")["id"] == "m1"


# --- Normalization ---------------------------------------------------------------------


@pytest.mark.parametrize("subject", ["=?utf-8?B?A?=", "=?utf-8?B?abcde?="])
def test_malformed_encoded_subject_keeps_its_source_value(tmp_path: Path, subject: str) -> None:
    ws = _workspace(tmp_path, message("m1", subject=subject))

    assert ws.snapshot().manifest_status == "COMPLETED"
    assert analyze_message(message("m1", subject=subject)).headers.first("subject") == subject


@pytest.mark.parametrize(
    ("header", "expected"),
    [
        ("=?utf-8?Q?Dupont=2C_Jean?= <jean@x.fr>", ("Dupont, Jean", "jean@x.fr")),
        ("=?utf-8?Q?jean=40y.fr?= <j@x.fr>", ("jean@y.fr", "j@x.fr")),
        ('"Dupont, Jean" <jean@x.fr>', ("Dupont, Jean", "jean@x.fr")),
    ],
)
def test_addresses_are_split_before_names_are_decoded(
    header: str, expected: tuple[str, str]
) -> None:
    addresses = analyze_message(message("m1", sender=header)).addresses["from"]

    assert [(item.display_name, item.address) for item in addresses] == [expected]


def test_large_body_supplied_as_attachment_reaches_current(tmp_path: Path) -> None:
    payload = {
        "partId": "",
        "mimeType": "text/html",
        "filename": "",
        "headers": [],
        "body": {"size": 11, "attachmentId": "ANG"},
    }
    ws = _workspace(tmp_path, message("m1", payload=payload))
    ws.mailbox.attachment_data["ANG"] = b64("<p>long</p>")
    baseline = ws.baseline()
    ws.mailbox.stored["m2"] = message("m2", payload=payload, history_id="110")
    ws.mailbox.history_records = [added(110, "m2")]
    ws.mailbox.history_id = "120"

    current = ws.project(baseline, ws.incremental().run_id)

    assert [row["html_body"] for row in ws.current(current)] == ["<p>long</p>"] * 2
    assert ws.current(current, "attachments") == []
    raw = RawMessageWriter(ws.artifacts).read(baseline, "m1")
    assert raw["payload"]["body"] == {"size": 11, "attachmentId": "ANG"}


def test_text_part_with_filename_stays_an_attachment() -> None:
    payload = {
        "mimeType": "text/plain",
        "filename": "notes.txt",
        "headers": [],
        "body": {"size": 3, "data": b64("abc")},
    }

    analysis = analyze_message(message("m1", payload=payload))

    assert analysis.text_body is None
    assert len(analysis.attachments) == 1


def test_downloaded_attachments_are_reported_in_current(tmp_path: Path) -> None:
    payload = {
        "mimeType": "multipart/mixed",
        "filename": "",
        "headers": [],
        "body": {"size": 0},
        "parts": [
            {
                "partId": "1",
                "mimeType": "application/pdf",
                "filename": "a.pdf",
                "headers": [],
                "body": {"size": 7, "attachmentId": "PDF"},
            }
        ],
    }
    ws = _workspace(tmp_path, message("m1", payload=payload))
    ws.mailbox.attachment_data["PDF"] = b64("PDFDATA")
    baseline = ws.baseline(download_attachments=True)

    row = ws.current(ws.project(baseline), "attachments")[0]

    assert row["download_status"] == "DOWNLOADED"
    assert row["storage_uri"]
    assert row["content_hash_sha256"]


# --- Current State projection ----------------------------------------------------------


def test_second_projection_converges_after_a_label_change(tmp_path: Path) -> None:
    ws = _workspace(tmp_path)
    baseline = ws.baseline()
    ws.mailbox.history_records = [labels_changed(110, "m1", add=["X"])]
    ws.mailbox.history_id = "120"
    first = ws.incremental().run_id
    ws.project(baseline, first)
    ws.mailbox.stored["m2"] = message("m2", history_id="125")
    ws.mailbox.history_records.append(added(125, "m2"))
    ws.mailbox.history_id = "130"
    second = ws.incremental().run_id

    result = ws.project(baseline, first, second)

    threads = {row["thread_id"]: row["history_id"] for row in ws.current(result, "threads")}
    assert threads == {"t-m1": "110", "t-m2": "125"}


def _one_addition(ws: Workspace) -> tuple[UUID, UUID]:
    baseline = ws.baseline()
    ws.mailbox.stored["m2"] = message("m2", history_id="110")
    ws.mailbox.history_records = [added(110, "m2")]
    ws.mailbox.history_id = "120"
    return baseline, ws.incremental().run_id


def test_candidate_only_projection_can_be_promoted_later(tmp_path: Path) -> None:
    ws = _workspace(tmp_path)
    baseline, delta = _one_addition(ws)
    assert not ws.project(baseline, delta, candidate_only=True).promoted

    result = ws.project(baseline, delta)

    assert result.promoted
    assert ws.current_ids(result) == ["m1", "m2"]


def test_failed_projection_can_be_retried_once_repaired(tmp_path: Path) -> None:
    ws = _workspace(tmp_path)
    baseline, delta = _one_addition(ws)
    raw = next(ws.artifacts.root.rglob("message-m2-full.json"))
    hidden = raw.with_suffix(".bak")
    raw.rename(hidden)
    with pytest.raises(RuntimeError, match="RAW message is required"):
        ws.project(baseline, delta)
    hidden.rename(raw)

    assert ws.current_ids(ws.project(baseline, delta)) == ["m1", "m2"]


def test_message_unavailable_at_hydration_does_not_block_projection(tmp_path: Path) -> None:
    ws = _workspace(tmp_path)
    baseline = ws.baseline()
    ws.mailbox.history_records = [added(110, "gone")]
    ws.mailbox.history_id = "120"
    delta = ws.incremental()
    assert delta.messages_unavailable == 1

    result = ws.project(baseline, delta.run_id)

    assert ws.current_ids(result) == ["m1"]
    assert result.unavailable_messages == 1


def test_new_baseline_replaces_current_only_on_request(tmp_path: Path) -> None:
    ws = _workspace(tmp_path)
    baseline, delta = _one_addition(ws)
    ws.project(baseline, delta)
    ws.mailbox.history_id = "500"
    del ws.mailbox.stored["m1"]
    snapshot = ws.snapshot()
    ws.bootstrap(snapshot.run_id)

    with pytest.raises(ProjectionGapError, match="another normalized baseline"):
        ws.project(snapshot.run_id)
    result = ws.project(snapshot.run_id, replace_baseline=True)

    assert ws.current_ids(result) == ["m2"]
    ws.mailbox.history_records = [deleted(510, "m2"), added(511, "m4")]
    ws.mailbox.stored["m4"] = message("m4", history_id="511")
    ws.mailbox.history_id = "520"
    ws.commit(snapshot.run_id, "500")
    following = ws.incremental().run_id
    assert ws.current_ids(ws.project(snapshot.run_id, following)) == ["m4"]


def test_current_keeps_the_spam_and_trash_scope_of_its_baseline(tmp_path: Path) -> None:
    ws = _workspace(tmp_path, message("m1"), message("m2", labels=["TRASH"]), message("m3"))
    baseline = ws.baseline()
    ws.mailbox.stored["m2"] = message("m2", labels=["INBOX"], history_id="110")
    ws.mailbox.stored["spam"] = message("spam", labels=["SPAM"], history_id="111")
    ws.mailbox.history_records = [
        labels_changed(110, "m2", add=["INBOX"], remove=["TRASH"]),
        added(111, "spam"),
        labels_changed(112, "m3", add=["TRASH"]),
    ]
    ws.mailbox.history_id = "120"
    first = ws.incremental().run_id

    assert ws.current_ids(ws.project(baseline, first)) == ["m1", "m2"]

    ws.mailbox.stored["m3"] = message("m3", history_id="125")
    ws.mailbox.history_records.append(labels_changed(125, "m3", remove=["TRASH"]))
    ws.mailbox.history_id = "130"
    second = ws.incremental().run_id
    assert ws.current_ids(ws.project(baseline, first, second)) == ["m1", "m2", "m3"]


def test_baseline_including_spam_and_trash_keeps_them_in_current(tmp_path: Path) -> None:
    ws = _workspace(tmp_path, message("m1"), message("m2", labels=["TRASH"]))
    baseline = ws.baseline(include_spam_trash=True)
    ws.mailbox.stored["spam"] = message("spam", labels=["SPAM"], history_id="111")
    ws.mailbox.history_records = [added(111, "spam")]
    ws.mailbox.history_id = "120"

    result = ws.project(baseline, ws.incremental().run_id)

    assert ws.current_ids(result) == ["m1", "m2", "spam"]


# --- Local persistence -----------------------------------------------------------------


def test_only_one_concurrent_checkpoint_promotion_wins(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    ws = _workspace(tmp_path)
    ws.commit(uuid4(), "100")
    original = LocalCheckpointStore._load_optional

    def slow_load(self: LocalCheckpointStore, path: Path) -> GmailCheckpoint | None:
        loaded = original(self, path)
        if path.name == "committed.json":
            time.sleep(0.1)
        return loaded

    monkeypatch.setattr(LocalCheckpointStore, "_load_optional", slow_load)
    outcomes: list[str] = []

    def promote(history_id: str) -> None:
        store = LocalCheckpointStore(tmp_path / "control")
        candidate = GmailCheckpoint.candidate(
            account_id=ACCOUNT_ID, history_id=history_id, run_id=uuid4()
        )
        store.save_candidate(candidate)
        try:
            store.commit(candidate, expected_committed_history_id="100")
        except CheckpointConflictError:
            outcomes.append("conflict")
        else:
            outcomes.append(history_id)

    threads = [threading.Thread(target=promote, args=(value,)) for value in ("120", "115")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert outcomes.count("conflict") == 1
    winner = next(value for value in outcomes if value != "conflict")
    committed = ws.checkpoints.load_committed(ACCOUNT_ID)
    assert committed is not None and committed.history_id == winner


def test_private_artifact_store_restricts_permissions(tmp_path: Path) -> None:
    from gmail_ingestion.persistence import PrivateArtifactStore

    store = PrivateArtifactStore(tmp_path / "artifacts")
    RawMessageWriter(store).write(uuid4(), "m1", message("m1"))
    store.write_json("gmail.messages", uuid4(), "manifest.json", {})

    files = [path for path in store.root.rglob("*") if path.is_file()]
    assert len(files) == 2
    assert {stat.S_IMODE(path.stat().st_mode) for path in files} == {0o600}
    assert stat.S_IMODE((store.root / "runs").stat().st_mode) == 0o700


def test_private_artifact_store_never_exposes_a_partial_raw(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from pyingestkit.core.exceptions import StorageError

    from gmail_ingestion.persistence import PrivateArtifactStore, private_artifact_store

    store = PrivateArtifactStore(tmp_path / "artifacts")
    writer = RawMessageWriter(store)
    run_id = uuid4()

    def crash(_: int) -> None:
        raise OSError("disk full")

    with monkeypatch.context() as patched:
        patched.setattr(private_artifact_store.os, "fsync", crash)
        with pytest.raises(OSError, match="disk full"):
            writer.write(run_id, "m1", message("m1"))
    assert not [path for path in store.root.rglob("*") if path.is_file()]

    writer.write(run_id, "m1", message("m1"))
    with pytest.raises(StorageError, match="immutable"):
        writer.write(run_id, "m1", message("m1"))


def test_candidate_left_by_an_older_release_is_recomputed(tmp_path: Path) -> None:
    ws = _workspace(tmp_path)
    baseline, delta = _one_addition(ws)
    ws.project(baseline, delta, candidate_only=True)
    _rewrite_candidate_as_diverging(ws)

    assert ws.current_ids(ws.project(baseline, delta)) == ["m1", "m2"]


def _rewrite_candidate_as_diverging(ws: Workspace) -> None:
    path = next((ws.root / "control").rglob("candidates/proj_*.json"))
    candidate_id = path.stem
    store = LocalProjectionDatasetStore(ws.projections)
    rows = store.read_candidate(ACCOUNT_ID, candidate_id, table_names=CURRENT_PROJECTION_TABLES)
    rows["messages"][0]["subject"] = "computed with older rules"
    digest = logical_projection_digest(rows, table_names=CURRENT_PROJECTION_TABLES)
    store.write_candidate(
        ACCOUNT_ID,
        candidate_id,
        rows,
        logical_digest=digest,
        table_names=CURRENT_PROJECTION_TABLES,
    )
    payload = json.loads(path.read_text(encoding="utf-8"))
    payload["state"]["logical_digest"] = payload["manifest"]["logical_digest"] = digest
    path.write_text(json.dumps(payload), encoding="utf-8")


def test_current_from_an_older_release_is_recomputed_from_its_baseline(tmp_path: Path) -> None:
    ws = _workspace(tmp_path)
    baseline, first = _one_addition(ws)
    current = ws.project(baseline, first)
    manifest = (
        ws.projections.version_data_dir(ACCOUNT_ID, current.projection_id) / "projection-data.json"
    )
    payload = json.loads(manifest.read_text(encoding="utf-8"))
    del payload["reducer_version"]
    manifest.write_text(json.dumps(payload), encoding="utf-8")
    ws.mailbox.history_records.append(labels_changed(125, "m1", add=["X"]))
    ws.mailbox.history_id = "130"
    second = ws.incremental().run_id

    result = ws.project(baseline, first, second)

    assert result.incremental_batch_count == 2
    assert result.promoted


@pytest.mark.parametrize("seed", range(25))
def test_current_matches_the_mailbox_after_random_activity(tmp_path: Path, seed: int) -> None:
    """Current equals the live mailbox after every run, interrupted runs included."""
    rng = random.Random(seed)
    ws = _workspace(tmp_path, *(message(f"m{index}") for index in range(4)))
    ws.range_size = 1 + seed % 3
    box = ws.mailbox
    baseline = ws.baseline()
    clock = 100
    runs: list[UUID] = []
    for step in range(5):
        for number in range(rng.randint(1, 5)):
            clock += rng.randint(1, 3)
            target = rng.choice(sorted(box.stored)) if box.stored else None
            action = rng.choice(["add", "delete", "label", "trash", "restore", "spam"])
            if target is None or action in {"add", "spam"}:
                target = f"n{step}-{number}"
                labels = ["SPAM"] if action == "spam" else ["INBOX"]
                box.stored[target] = message(target, labels=labels)
                box.history_records.append(added(clock, target))
            elif action == "delete":
                del box.stored[target]
                box.history_records.append(deleted(clock, target))
                continue
            else:
                current = set(box.stored[target]["labelIds"])
                label = {"label": rng.choice(["X", "Y"])}.get(action, "TRASH")
                removing = label in current if action == "label" else action == "restore"
                if removing != (label in current):
                    continue
                box.stored[target] = message(target, labels=sorted(current ^ {label}))
                change = {"remove": [label]} if removing else {"add": [label]}
                box.history_records.append(labels_changed(clock, target, **change))
            box.stored[target]["historyId"] = str(clock)
        clock += 1
        box.history_id = str(clock)
        if box.stored and rng.random() < 0.4:
            box.failures[rng.choice(sorted(box.stored))] = [_permanent()]
            try:
                runs.append(ws.incremental().run_id)
            except GmailApiError:
                runs.append(ws.incremental().run_id)
            box.failures.clear()
        else:
            runs.append(ws.incremental().run_id)

        result = ws.project(baseline, *runs)

        expected = {
            (item["id"], label)
            for item in box.stored.values()
            if not {"SPAM", "TRASH"} & set(item["labelIds"])
            for label in item["labelIds"]
        }
        actual = {
            (row["message_id"], row["label_id"]) for row in ws.current(result, "message_labels")
        }
        assert actual == expected
