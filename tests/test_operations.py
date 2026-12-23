import json
import os
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing

import pytest

from aeroflow.infrastructure import observability, operations
from aeroflow.infrastructure.catalog import Catalog
from aeroflow.infrastructure.observability import bind, event, operation
from aeroflow.infrastructure.operations import checkpoint, stage


def test_existing_catalog_migration_preserves_old_jobs(tmp_path):
    with closing(sqlite3.connect(tmp_path / "catalog.sqlite3")) as db, db:
        db.executescript("""
            CREATE TABLE jobs(job_id TEXT PRIMARY KEY,status TEXT,current_stage TEXT,
                created_at TEXT,started_at TEXT,finished_at TEXT,batch_id TEXT,error TEXT);
            INSERT INTO jobs VALUES('old','failed','gold','2026-01-01',NULL,NULL,NULL,'original');
        """)
    for _ in range(2):
        catalog = Catalog(tmp_path)
        (old,) = catalog.jobs()
        assert (
            old.error == "original"
            and old.execution_id is None
            and old.progress is None
        )
        assert catalog.operations.history() == []


def test_checkpoint_throttling_and_interrupt(tmp_path, monkeypatch):
    store = Catalog(tmp_path).operations
    clock = 10
    monkeypatch.setattr(operations, "perf_counter", lambda: clock)
    with (
        pytest.raises(KeyboardInterrupt),
        store.track("silver", 1) as record,
        stage("silver"),
    ):
        checkpoint(20, 1)
        checkpoint(40, 2)
        assert store.stages(record.execution_id)[0]["input_rows"] == 20
        clock += 1
        checkpoint(60, 3)
        raise KeyboardInterrupt
    (row,) = store.history(execution_id=record.execution_id)
    (last,) = store.stages(record.execution_id)
    assert row["status"] == last["status"] == "interrupted"
    assert last["input_rows"] == 60 and last["quarantine_rows"] == 3
    with pytest.raises(ValueError):
        store.history(limit=-1)


def test_recovery_after_process_exit_preserves_live_work(tmp_path):
    store = Catalog(tmp_path).operations
    script = """
import os, sys
from pathlib import Path
from aeroflow.infrastructure.catalog import Catalog
from aeroflow.infrastructure.operations import stage
with Catalog(Path(sys.argv[1])).operations.track('pipeline',1), stage('bronze'):
    os._exit(17)
"""
    with store.track("pipeline", 1) as active:
        result = subprocess.run(
            [sys.executable, "-c", script, str(tmp_path)], check=False, timeout=20
        )
        assert result.returncode == 17
        store.recover()
        dead, live = store.history()
        assert (
            live["execution_id"] == active.execution_id and live["status"] == "running"
        )
        assert dead["status"] == "interrupted" and dead["duration_seconds"] is None
        assert store.stages(dead["execution_id"])[0]["status"] == "interrupted"
    assert not list(tmp_path.glob(".aeroflow-*.lock"))


def test_worker_recovery_keeps_last_known_progress(tmp_path):
    catalog = Catalog(tmp_path)
    with closing(sqlite3.connect(tmp_path / "catalog.sqlite3")) as db, db:
        db.execute(
            "INSERT INTO jobs(job_id,status,created_at) VALUES('j','running','2026-01-01')"
        )
        db.execute("""INSERT INTO executions(execution_id,job_id,kind,total_sources,status,started_at)
            VALUES('e','j','job',1,'running','2026-01-01')""")
        db.execute("""INSERT INTO execution_stages(execution_id,position,stage,status,input_rows)
            VALUES('e',1,'silver','running',200)""")
    assert catalog.recover() == ["j"]
    assert catalog.recover() == []
    (job,) = catalog.jobs()
    assert job.status == catalog.operations.history()[0]["status"] == "interrupted"
    assert job.progress.processed_rows == 200 and job.progress.elapsed_seconds is None
    assert job.summary.alerts == ["interrupted"]
    assert catalog.operations.stages("e")[0]["status"] == "interrupted"


def test_relative_alerts_need_comparable_fresh_work(tmp_path, monkeypatch):
    store = Catalog(tmp_path).operations
    clock = 0
    monkeypatch.setattr(operations, "perf_counter", lambda: clock)

    def run(duration, quarantine, *, rows=100, reused=False):
        nonlocal clock
        with store.track("silver", 1) as record, stage("silver"):
            clock += duration
            bind(input_rows=rows, quarantine_rows=quarantine, reused=reused)
        return store.detail(record.execution_id)["summary"]["alerts"]

    assert run(1, 1) == ["quarantine"]
    for n in range(6):
        assert run(0.01, 0, reused=True) == []
        assert run(1, 0, rows=10000) == []
    for duration in [0.9, 1, 1.1, 1.2]:
        assert run(duration, 1) == ["quarantine"]
    assert set(run(10, 25)) == {"high_quarantine", "slow_processing"}
    assert run(10, 25, reused=True) == ["quarantine"]


def test_optional_jsonl_is_bounded_safe_and_independent_of_stderr(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.delenv("AEROFLOW_LOG_LEVEL", raising=False)
    monkeypatch.setenv("AEROFLOW_LOG_DIR", str(tmp_path))
    monkeypatch.setattr(observability, "_LOG_BYTES", 200)
    for _ in range(5):
        with operation("cli", root=True, command="pipeline"):
            event("test")
    files = list(tmp_path.glob("aeroflow.jsonl*"))
    assert len(files) == 4
    assert all(json.loads(path.read_text())["execution_id"] for path in files)
    monkeypatch.setenv("AEROFLOW_LOG_DIR", str(files[0]))
    event("unwritable")
    assert capsys.readouterr().err == ""


def test_concurrent_jsonl_writes(tmp_path, monkeypatch):
    monkeypatch.setenv("AEROFLOW_LOG_DIR", os.fspath(tmp_path))
    monkeypatch.setenv("AEROFLOW_LOG_LEVEL", "INFO")
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(lambda n: event("test", number=n), range(16)))
    lines = (tmp_path / "aeroflow.jsonl").read_text().splitlines()
    assert sorted(json.loads(line)["number"] for line in lines) == list(range(16))
