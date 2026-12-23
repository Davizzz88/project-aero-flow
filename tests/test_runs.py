import json
import sqlite3
import subprocess
import sys

import pytest

from aeroflow.infrastructure import runs
from aeroflow.ingestion.local import ingest_local


def read_runs(target):
    with sqlite3.connect(target / "ingestion_runs.sqlite3") as database:
        return database.execute(
            "SELECT status, source_name, checksum, error_type FROM runs ORDER BY rowid"
        ).fetchall()


def test_success_duplicate_and_failure_are_recorded(tmp_path):
    source = tmp_path / "flights.csv"
    source.write_bytes(b"data")
    target = tmp_path / "bronze"
    result = ingest_local(source, target, "BTS")

    assert ingest_local(source, target, "BTS") == result

    with pytest.raises(FileNotFoundError):
        ingest_local(tmp_path / "missing.csv", target, "BTS")

    runs = read_runs(target)

    assert [run[0] for run in runs] == ["succeeded", "succeeded", "failed"]
    assert runs[0][2] == runs[1][2] == result.stem
    assert runs[2][3] == "FileNotFoundError"


def test_rejects_concurrent_execution(tmp_path):
    source = tmp_path / "file.csv"
    source.write_bytes(b"data")
    target = tmp_path / "bronze"
    target.mkdir()

    with runs.exclusive_lock(target), pytest.raises(RuntimeError, match="active"):
        ingest_local(source, target, "BTS")

    assert ingest_local(source, target, "BTS").exists()


def test_logging_failure_does_not_affect_publication(tmp_path, monkeypatch):
    class BrokenStream:
        def write(self, text):
            raise OSError("log destination unavailable")

    source = tmp_path / "file.csv"
    source.write_bytes(b"data")
    monkeypatch.setenv("AEROFLOW_LOG_LEVEL", "DEBUG")
    with monkeypatch.context() as patch:
        patch.setattr(sys, "stderr", BrokenStream())
        result = ingest_local(source, tmp_path / "bronze", "BTS")
    assert result.read_bytes() == b"data"
    assert read_runs(tmp_path / "bronze")[0][0] == "succeeded"


def test_abrupt_process_exit_is_recovered_on_retry(tmp_path, monkeypatch, capsys):
    source = tmp_path / "file.csv"
    source.write_bytes(b"data")
    target = tmp_path / "bronze"
    script = """
import os, sys
from pathlib import Path
from aeroflow.ingestion import local
real_link = local.os.link
def crash_after_publication(src, dst):
    result = real_link(src, dst)
    if str(dst).endswith('.raw'):
        os._exit(7)
    return result
local.os.link = crash_after_publication
local.ingest_local(Path(sys.argv[1]), Path(sys.argv[2]), 'BTS')
"""
    process = subprocess.run(
        [sys.executable, "-c", script, str(source), str(target)], check=False
    )

    assert process.returncode == 7
    assert read_runs(target)[0][0] == "running"
    assert len(list(target.glob(".ingest-stage-*"))) == 1
    assert len(list(target.glob("*.raw"))) == 1

    monkeypatch.setenv("AEROFLOW_LOG_LEVEL", "INFO")
    result = ingest_local(source, target, "BTS")
    events = [json.loads(line) for line in capsys.readouterr().err.splitlines()]
    interrupted = next(e for e in events if e["event"] == "run.interrupted")
    assert interrupted["level"] == "WARNING"
    assert interrupted["run_id"] != events[-1]["run_id"]
    assert events[-1]["metadata_recovered"] and events[-1]["reused"]

    assert result.read_bytes() == b"data"
    assert result.with_suffix(".json").exists()
    assert [run[0] for run in read_runs(target)] == ["interrupted", "succeeded"]
    assert not list(target.glob(".ingest-stage-*"))


@pytest.mark.parametrize("winerror", [5, 32])
def test_brief_windows_rename_failure_retries_without_copying(
    tmp_path, monkeypatch, winerror
):
    stage, destination = tmp_path / "stage", tmp_path / "published"
    stage.mkdir()
    (stage / "artifact").write_bytes(b"verified")
    rename = runs.os.rename
    delays = []

    def busy_once(src, dst):
        if not delays:
            error = PermissionError("busy")
            error.winerror = winerror
            raise error
        rename(src, dst)

    monkeypatch.setattr(runs.time, "sleep", delays.append)
    monkeypatch.setattr(runs.os, "rename", busy_once)
    runs.publish_directory(stage, destination)

    assert len(delays) == 1
    assert not stage.exists()
    assert (destination / "artifact").read_bytes() == b"verified"


@pytest.mark.parametrize(
    ("winerror", "exists", "waits"), [(5, True, 0), (5, False, 5), (1, False, 0)]
)
def test_rename_retry_is_bounded_and_stops_on_conflict(
    tmp_path, monkeypatch, winerror, exists, waits
):
    stage, destination = tmp_path / "stage", tmp_path / "published"
    stage.mkdir()
    if exists:
        destination.mkdir()
    delays = []

    def denied(src, dst):
        error = PermissionError("denied")
        error.winerror = winerror
        raise error

    monkeypatch.setattr(runs.time, "sleep", delays.append)
    monkeypatch.setattr(runs.os, "rename", denied)

    with pytest.raises(PermissionError, match="denied"):
        runs.publish_directory(stage, destination)

    assert len(delays) == waits
    assert stage.exists()
    assert destination.exists() == exists
