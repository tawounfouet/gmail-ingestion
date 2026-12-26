import importlib
import re
from pathlib import Path

import pytest
from fake_mailbox import ACCOUNT_ID, FakeMailbox, Workspace, added, message
from typer.main import get_command
from typer.testing import CliRunner

import gmail_ingestion
from gmail_ingestion.api import GmailApiError
from gmail_ingestion.application import FullMessageSnapshot, ReliableIncrementalSync
from gmail_ingestion.cli import app

runner = CliRunner()


def test_package_version() -> None:
    assert gmail_ingestion.__version__


def test_cli_help_exposes_gmail_commands() -> None:
    result = runner.invoke(app, ["--help"])
    assert result.exit_code == 0
    assert "auth" in result.stdout
    assert "profile" in result.stdout
    assert "project" in result.stdout
    assert "labels" in result.stdout
    assert "snapshot" in result.stdout
    assert "range" in result.stdout
    assert "incremental" in result.stdout


def test_cli_version() -> None:
    result = runner.invoke(app, ["version"])
    assert result.exit_code == 0
    assert result.stdout.strip() == gmail_ingestion.__version__


def test_labels_help_renders() -> None:
    result = runner.invoke(app, ["labels", "--help"])
    assert result.exit_code == 0
    assert result.exception is None


def test_snapshot_help_and_attachment_options_are_registered() -> None:
    result = runner.invoke(app, ["snapshot", "--help"])
    assert result.exit_code == 0
    assert result.exception is None

    command = get_command(app)
    snapshot = command.commands["snapshot"]
    parameter_names = {parameter.name for parameter in snapshot.params}
    assert "download_attachments" in parameter_names
    assert "max_attachment_bytes" in parameter_names
    assert "query" in parameter_names
    assert "label_ids" in parameter_names
    assert "after" in parameter_names
    assert "before" in parameter_names
    assert "last_days" in parameter_names
    assert "timezone" in parameter_names


def test_range_help_and_date_options_are_registered() -> None:
    result = runner.invoke(app, ["range", "--help"])
    assert result.exit_code == 0
    assert result.exception is None

    command = get_command(app)
    range_command = command.commands["range"]
    parameter_names = {parameter.name for parameter in range_command.params}
    assert "after" in parameter_names
    assert "before" in parameter_names
    assert "last_days" in parameter_names
    assert "timezone" in parameter_names
    assert "query" in parameter_names
    assert "label_ids" in parameter_names


def test_incremental_help_and_checkpoint_options_are_registered() -> None:
    result = runner.invoke(app, ["incremental", "--help"])
    assert result.exit_code == 0
    assert result.exception is None

    command = get_command(app)
    incremental = command.commands["incremental"]
    parameter_names = {parameter.name for parameter in incremental.params}
    assert "checkpoint_root" in parameter_names
    assert "artifact_root" in parameter_names
    assert "max_results" in parameter_names
    assert "auto_full_resync" in parameter_names



def test_project_help_and_projection_options_are_registered() -> None:
    result = runner.invoke(app, ["project", "--help"])
    assert result.exit_code == 0
    assert result.exception is None

    command = get_command(app)
    project = command.commands["project"]
    parameter_names = {parameter.name for parameter in project.params}
    assert "account_id" in parameter_names
    assert "baseline_run_id" in parameter_names
    assert "delta_run_ids" in parameter_names
    assert "baseline_dataset_version" in parameter_names
    assert "artifact_root" in parameter_names
    assert "projection_root" in parameter_names
    assert "candidate_only" in parameter_names


def test_failed_commands_print_the_run_id_to_resume(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    mailbox = FakeMailbox([message("m1")])
    mailbox.failures["profile"] = [GmailApiError("forbidden", status_code=403)] * 2
    provider = Workspace(tmp_path / "unused", mailbox).provider
    for command in ("snapshot", "incremental"):
        module = importlib.import_module(f"gmail_ingestion.cli.{command}")
        monkeypatch.setattr(module, "build_provider", lambda *_: provider)
    monkeypatch.setattr(FullMessageSnapshot.__init__, "__kwdefaults__", {
        **(FullMessageSnapshot.__init__.__kwdefaults__ or {}),
        "client_factory": lambda **_: mailbox,
    })
    monkeypatch.setattr(ReliableIncrementalSync.__init__, "__kwdefaults__", {
        **(ReliableIncrementalSync.__init__.__kwdefaults__ or {}),
        "client_factory": lambda **_: mailbox,
    })

    snapshot = runner.invoke(app, ["snapshot", "--artifact-root", str(tmp_path / "a")])
    incremental = runner.invoke(
        app,
        [
            "incremental",
            "--artifact-root",
            str(tmp_path / "a"),
            "--checkpoint-root",
            str(tmp_path / "c"),
        ],
    )

    for result in (snapshot, incremental):
        assert result.exit_code == 1
        assert re.search(r"Resume with: --run-id [0-9a-f-]{36}", result.output)


def test_projection_failure_is_reported_without_traceback(tmp_path: Path) -> None:
    ws = Workspace(tmp_path, FakeMailbox([message("m1")]))
    baseline = ws.baseline()
    ws.mailbox.stored["m2"] = message("m2", history_id="110")
    ws.mailbox.history_records = [added(110, "m2")]
    ws.mailbox.history_id = "120"
    delta = ws.incremental().run_id
    next(ws.artifacts.root.rglob("message-m2-full.json")).unlink()

    result = runner.invoke(
        app,
        [
            "project",
            "--account-id",
            ACCOUNT_ID,
            "--baseline-run-id",
            str(baseline),
            "--delta-run-id",
            str(delta),
            "--artifact-root",
            str(ws.artifacts.root),
            "--projection-root",
            str(tmp_path / "control"),
            "--checkpoint-root",
            str(tmp_path / "control"),
        ],
    )

    assert result.exit_code == 1
    assert "Projection failed: Persisted RAW message is required" in result.output
