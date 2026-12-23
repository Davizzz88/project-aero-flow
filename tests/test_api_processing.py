import csv
import io
import json
import shutil
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Event

import pytest
from fastapi.testclient import TestClient

from aeroflow.api import create_app
from aeroflow.api.observability import HttpMetrics
from aeroflow.cli import main
from aeroflow.infrastructure.catalog import Catalog
from aeroflow.jobs import worker
from aeroflow.validation import silver
from aeroflow.validation.profile import FLIGHT_COLUMNS

API = "/api/v1"


def flights(month=7):
    stream = io.StringIO()
    writer = csv.DictWriter(stream, fieldnames=FLIGHT_COLUMNS)
    writer.writeheader()
    writer.writerow(
        {
            "FlightDate": f"2026-{month:02d}-01",
            "Reporting_Airline": "AA",
            "Flight_Number_Reporting_Airline": "42",
            "Origin": "AAA",
            "OriginAirportID": "10",
            "Dest": "BBB",
            "DestAirportID": "20",
            "CRSDepTime": "0800",
            "CRSArrTime": "0900",
            "Cancelled": "0",
            "Diverted": "0",
            "DepDelay": "15",
        }
    )

    return stream.getvalue().encode()


def upload(client, month=7):
    response = client.post(
        f"{API}/files", files={"file": (f"{month}.csv", flights(month))}
    )

    assert response.status_code == 200, response.text

    return response.json()["file_id"]


def submit(client, keys):
    response = client.post(f"{API}/jobs", json={"file_ids": keys})

    assert response.status_code == 202

    job = response.json()

    assert job["file_ids"] == keys
    assert job["status"] == "pending"

    return job["job_id"]


def finish(client, job_id, expected="completed"):
    deadline = time.monotonic() + 15

    while time.monotonic() < deadline:
        response = client.get(f"{API}/jobs/{job_id}")

        assert response.status_code == 200

        job = response.json()

        if job["status"] not in {"pending", "running"}:
            assert job["status"] == expected, job
            assert job["started_at"] <= job["finished_at"]
            return job

        time.sleep(0.04)

    pytest.fail("Worker did not finish")


def test_progress_while_writing_and_after_reuse(tmp_path, monkeypatch):
    entered, resume = Event(), Event()
    save = silver.checkpoint

    def pause(rows, quarantined):
        save(rows, quarantined)
        entered.set()
        assert resume.wait(10)

    monkeypatch.setattr(silver, "checkpoint", pause)
    with TestClient(create_app(data_root=tmp_path)) as client:
        key = upload(client)
        job_id = submit(client, [key, key])
        try:
            assert entered.wait(10)
            response = client.get(f"{API}/jobs/{job_id}")
            job = response.json()
            assert job["status"] == "running" and job["current_stage"] == "silver"
            assert job["summary"] is None
            running = client.get(f"{API}/executions/{job['execution_id']}").json()
            assert (
                running["summary"] is None and running["stages"][0]["input_rows"] == 1
            )
            assert (
                job["execution_id"]
                and job["execution_id"] != response.headers["X-Execution-ID"]
            )
            progress = job["progress"]
            assert progress["total_sources"] == 2
            assert progress["completed_sources"] == 0
            assert progress["current_source"] == progress["processed_rows"] == 1
            assert progress["gold_processed_rows"] == progress["quarantine_rows"] == 0
            assert progress["elapsed_seconds"] >= 0
        finally:
            resume.set()
        result = finish(client, job_id)
        assert job["execution_id"] == result["execution_id"]
        done = result["progress"]
        assert done["completed_sources"] == 2 and done["current_source"] is None
        assert (
            done["processed_rows"]
            == done["reused_rows"]
            == done["gold_processed_rows"]
            == 1
        )
        second = finish(client, submit(client, [key, key]))["progress"]
        assert second["processed_rows"] == second["gold_processed_rows"] == 0
        assert second["reused_rows"] == 2
    catalog = Catalog(tmp_path)
    assert catalog.jobs(job_id)[0].progress.elapsed_seconds == done["elapsed_seconds"]
    (queue,) = catalog.operations.metrics()["queue"]
    assert queue["jobs"] == 2 and queue["status"] == "completed"
    assert queue["avg_wait_seconds"] >= 0 and queue["avg_duration_seconds"] > 0


def test_http_metrics_are_per_app_and_use_route_templates(tmp_path):
    app = create_app(data_root=tmp_path)
    with TestClient(app) as client:
        for key in ["a" * 32, "b" * 32]:
            assert client.get(f"{API}/jobs/{key}?secret=1").status_code == 404
        assert client.get("/private-c").status_code == 404
    rows = app.state.http_metrics.snapshot()
    assert {row["route"] for row in rows} == {None, f"{API}/jobs/{{job_id}}"}
    assert sum(row["requests"] for row in rows) == sum(row["4xx"] for row in rows) == 3
    assert "private" not in str(rows) and "secret" not in str(rows)
    fresh = create_app(batches=[])
    assert fresh.state.http_metrics.snapshot() == []
    with TestClient(fresh) as client:
        assert client.get(f"{API}/delays").status_code == 503
    assert fresh.state.http_metrics.snapshot()[0]["5xx"] == 1


def test_http_p95_window_keeps_lifetime_counts():
    metrics = HttpMetrics()
    for seconds in [100] * 100 + [1] * 1024:
        metrics.record("GET", None, 200, seconds)
    (row,) = metrics.snapshot()
    assert row["requests"] == 1124 and row["p95_seconds"] == 1
    assert row["avg_seconds"] == pytest.approx(11024 / 1124)


def test_log_directories_are_isolated_by_app_and_request(tmp_path, monkeypatch):
    monkeypatch.delenv("AEROFLOW_LOG_DIR", raising=False)
    monkeypatch.delenv("AEROFLOW_LOG_LEVEL", raising=False)
    first, second = tmp_path / "one", tmp_path / "two"
    with (
        TestClient(create_app(data_root=first)) as a,
        TestClient(create_app(data_root=second)) as b,
    ):
        requests = [
            (client.get(f"{API}/health").headers["X-Execution-ID"], root)
            for client, root in [(a, first), (b, second), (a, first)]
        ]
    for key, root in requests:
        assert key in (root / "logs" / "aeroflow.jsonl").read_text()
        other = second if root == first else first
        assert key not in (other / "logs" / "aeroflow.jsonl").read_text()


def test_diagnostics_and_job_summary_share_one_execution(tmp_path, monkeypatch):
    monkeypatch.delenv("AEROFLOW_LOG_DIR", raising=False)
    monkeypatch.delenv("AEROFLOW_LOG_LEVEL", raising=False)
    with TestClient(create_app(data_root=tmp_path)) as client:
        assert client.get(f"{API}/executions").json() == []
        file_id = upload(client)
        job = finish(client, submit(client, [file_id, file_id]))
        key = job["execution_id"]
        (item,) = client.get(f"{API}/executions?limit=1").json()
        assert item["execution_id"] == key and item["job_id"] == job["job_id"]
        totals = job["summary"]
        assert item["summary"] == totals
        assert (
            totals["input_rows"]
            == totals["accepted_rows"]
            == totals["retained_rows"]
            == 1
        )
        assert totals["reused_stages"] == 1 and totals["alerts"] == []
        detail = client.get(f"{API}/executions/{key}").json()
        assert [s["stage"] for s in detail.pop("stages")] == [
            "silver",
            "silver",
            "gold",
        ]
        assert detail == item
        (upload_item,) = client.get(f"{API}/executions?offset=1").json()
        assert upload_item["kind"] == "upload" and upload_item["summary"][
            "input_bytes"
        ] == len(flights())
        metrics = client.get(f"{API}/metrics").json()
        assert metrics["catalog"]["queue"][0]["jobs"] == 1
        assert any(
            r["route"] == f"{API}/executions/{{execution_id}}" for r in metrics["http"]
        )
        assert str(tmp_path) not in str(metrics) and "7.csv" not in str(item)
        for query in ["limit=0", "limit=1001", "offset=-1", f"offset={2**63}"]:
            assert client.get(f"{API}/executions?{query}").status_code == 422
        assert client.get(f"{API}/executions/bad").status_code == 422
        assert client.get(f"{API}/executions/{'f' * 32}").status_code == 404
    entries = [
        json.loads(line)
        for line in (tmp_path / "logs" / "aeroflow.jsonl").read_text().splitlines()
    ]
    assert any(e["event"] == "http.completed" for e in entries)
    assert any(
        e["event"] == "execution.summary" and e["execution_id"] == key for e in entries
    )
    assert "7.csv" not in str(entries)


def test_upload_job_query_and_restart(tmp_path, monkeypatch):
    monkeypatch.delenv("AEROFLOW_BATCH", raising=False)
    monkeypatch.setenv("AEROFLOW_DATA_ROOT", str(tmp_path))

    with TestClient(create_app()) as client:
        paths = client.get("/openapi.json").json()["paths"]

        assert (
            "multipart/form-data"
            in paths[f"{API}/files"]["post"]["requestBody"]["content"]
        )

        a, b = upload(client), upload(client, 8)
        duplicate = client.post(
            f"{API}/files", files={"file": ("copy.csv", flights())}
        ).json()

        assert duplicate == client.get(f"{API}/files/{a}").json()
        assert duplicate["filename"] == "7.csv"
        assert len(client.get(f"{API}/files").json()) == 2

        job_id = submit(client, [b, a, b])
        job = finish(client, job_id)

        assert job["file_ids"] == [b, a, b]

        key = job["batch_id"]
        batch = client.get(f"{API}/batches/{key}").json()

        assert set(batch["file_ids"]) == {a, b}
        assert batch["counts"]["retained"] == 2

        sources = client.get(f"{API}/batches/{key}/files").json()

        assert {s["filename"]: s["selected_copies"] for s in sources} == {
            "7.csv": 1,
            "8.csv": 2,
        }
        assert client.get(f"{API}/delays?group_by=month").json()["total"] == 2

        second = finish(client, submit(client, [a]))

        assert client.get(f"{API}/quality").status_code == 409
        assert (
            client.get(f"{API}/quality?batch_id={second['batch_id']}").json()["total"][
                "retained"
            ]
            == 1
        )
        assert (
            client.get(f"{API}/airlines?batch_id={key}").json()["items"][0]["records"]
            == 2
        )

    with TestClient(create_app()) as client:
        assert client.get(f"{API}/jobs").json() == [second, job]
        assert client.get(f"{API}/batches/{key}").json() == batch
        assert client.get(f"{API}/routes?batch_id={key}").json()["total"] == 1
        assert client.get(f"{API}/files/{a}").json() == duplicate

    with closing(sqlite3.connect(tmp_path / "bronze" / "ingestion_runs.sqlite3")) as db:
        assert db.execute("SELECT count(*) FROM runs").fetchone() == (3,)


def test_api_observes_cli_and_reindexes_existing_artifacts(tmp_path, capsys):
    root = tmp_path / "data"
    source = tmp_path / "test.csv"
    source.write_bytes(flights())

    with TestClient(create_app(data_root=root)) as client:
        assert client.get(f"{API}/batches").json() == []
        assert (
            main(["pipeline", "--source", str(source), "--data-root", str(root)]) == 0
        )

        result = json.loads(capsys.readouterr().out)
        key = Path(result["gold"]).name[:64]

        assert client.get(f"{API}/quality").json()["batch_id"] == key

        file_id = client.get(f"{API}/files").json()[0]["file_id"]

        assert finish(client, submit(client, [file_id]))["batch_id"] == key

    legacy = tmp_path / "legacy"

    for layer in ["bronze", "gold"]:
        shutil.copytree(root / layer, legacy / layer)

    with TestClient(create_app(data_root=legacy)) as client:
        assert client.get(f"{API}/files/{file_id}").json()["filename"] == "test.csv"
        assert client.get(f"{API}/batches").json()[0]["batch_id"] == key


def test_invalid_requests_do_not_publish_or_enqueue(tmp_path):
    with TestClient(
        create_app(data_root=tmp_path, max_upload_bytes=len(flights()))
    ) as client:
        for name, content, status in [
            ("../bad.csv", flights(), 422),
            ("report.txt", flights(), 422),
            ("bad.csv", b"wrong,header\n1,2", 422),
            ("bad.csv", b"\xff", 422),
            ("bad.csv", b"", 422),
            ("bad.csv", flights().splitlines()[0], 422),
            ("big.csv", flights() + b"!", 413),
            ("big.csv", b"x" * 100000, 413),
        ]:
            assert (
                client.post(f"{API}/files", files={"file": (name, content)}).status_code
                == status
            )

        assert (
            client.post(
                f"{API}/files",
                files={"file": ("ok.csv", flights())},
                headers={"Sec-Fetch-Site": "cross-site"},
            ).status_code
            == 403
        )

        assert client.get(f"{API}/files").json() == []

        key = upload(client)

        for keys, code in [([], 422), (["../file"], 422), ([key, "0" * 64], 404)]:
            assert (
                client.post(f"{API}/jobs", json={"file_ids": keys}).status_code == code
            )

        assert client.get(f"{API}/jobs").json() == []
        assert client.get(f"{API}/jobs/{'0' * 32}").status_code == 404
        assert client.get(f"{API}/files/{'0' * 64}").status_code == 404


def test_failure_does_not_block_next_job(tmp_path):
    with TestClient(create_app(data_root=tmp_path)) as client:
        bad, good = upload(client), upload(client, 8)
        (tmp_path / "bronze" / f"{bad}.raw").write_bytes(b"corrupt")
        failed = submit(client, [bad])
        next_job = submit(client, [good])
        error = finish(client, failed, "failed")

        assert error["current_stage"] == "silver"
        assert error["batch_id"] is None and str(tmp_path) not in error["error"]

        batch_id = finish(client, next_job)["batch_id"]

        assert len(client.get(f"{API}/batches").json()) == 1
        (tmp_path / "gold" / f"{batch_id}-v2" / "lineage.parquet").write_bytes(
            b"corrupt"
        )
        assert client.get(f"{API}/routes").status_code == 503


def test_pending_recovery_and_single_worker(tmp_path, capsys, monkeypatch):
    monkeypatch.setenv("AEROFLOW_LOG_LEVEL", "WARNING")
    with TestClient(create_app(data_root=tmp_path)) as client:
        key = upload(client)

    catalog = Catalog(tmp_path)
    old = catalog.enqueue([key])

    assert catalog.claim() is not None

    pending = catalog.enqueue([key])

    with TestClient(create_app(data_root=tmp_path)) as client:
        with pytest.raises(RuntimeError), worker(catalog):
            pytest.fail("Second worker acquired the lock")
        finish(client, old.job_id, "interrupted")
        finish(client, pending.job_id)

        assert client.get(f"{API}/quality").json()["total"]["retained"] == 1

    (warning,) = [json.loads(line) for line in capsys.readouterr().err.splitlines()]
    assert warning["event"] == "job.interrupted"
    assert warning["job_id"] == old.job_id


def test_trace_upload_queue_worker_and_query(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("AEROFLOW_LOG_LEVEL", "INFO")
    with TestClient(create_app(data_root=tmp_path)) as client:
        response = client.post(
            f"{API}/files", files={"file": ("private.csv", flights())}
        )
        file_id = response.json()["file_id"]
        uploaded = response.headers["X-Execution-ID"]
        response = client.post(f"{API}/jobs", json={"file_ids": [file_id]})
        submitted = response.headers["X-Execution-ID"]
        job_id = response.json()["job_id"]
        batch_id = finish(client, job_id)["batch_id"]
        response = client.get(f"{API}/quality")
        queried = response.headers["X-Execution-ID"]
        assert response.json()["batch_id"] == batch_id

    raw = capsys.readouterr().err
    assert "private.csv" not in raw
    events = [json.loads(line) for line in raw.splitlines()]

    def one(name):
        (row,) = [e for e in events if e["event"] == name]
        return row

    assert (
        one("file.uploaded")["execution_id"]
        == one("bronze.completed")["execution_id"]
        == uploaded
    )
    assert (
        one("file.uploaded")["file_id"] == one("silver.completed")["file_id"] == file_id
    )
    assert one("job.queued")["execution_id"] == submitted
    assert one("batch.selected")["execution_id"] == queried
    assert one("batch.selected")["batch_id"] == batch_id
    worker_id = one("job.started")["execution_id"]
    assert (
        Catalog(tmp_path).jobs(one("job.started")["job_id"])[0].execution_id
        == worker_id
    )
    assert len({uploaded, submitted, worker_id, queried}) == 4
    assert one("job.queued")["job_id"] == job_id
    for name in ("silver.completed", "gold.completed", "job.completed"):
        assert one(name)["job_id"] == job_id
        assert one(name)["execution_id"] == worker_id
    assert one("job.completed")["batch_id"] == batch_id
    assert any(e.get("route") == "/api/v1/jobs/{job_id}" for e in events)


def test_http_context_isolated_and_redacted_even_before_routing(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.setenv("AEROFLOW_LOG_LEVEL", "INFO")
    with TestClient(create_app(data_root=tmp_path)) as client:
        with ThreadPoolExecutor(max_workers=4) as pool:
            responses = list(pool.map(client.get, [f"{API}/health?token=private"] * 8))
        responses.append(client.get("/private-not-found"))
        responses.append(
            client.post(
                f"{API}/files",
                headers={"sec-fetch-site": "cross-site", "X-Execution-ID": "private"},
            )
        )
    ids = {r.headers["X-Execution-ID"]: r.status_code for r in responses}
    assert len(ids) == 10
    assert [r.status_code for r in responses[-2:]] == [404, 403]
    raw = capsys.readouterr().err
    assert "private" not in raw
    events = [json.loads(line) for line in raw.splitlines()]
    assert {
        e["execution_id"]: e["status_code"]
        for e in events
        if e["event"] == "http.completed"
    } == ids


def test_read_only_failure_logs_status_without_raw_input(monkeypatch, capsys):
    monkeypatch.setenv("AEROFLOW_LOG_LEVEL", "ERROR")
    with TestClient(create_app(batches=[])) as client:
        response = client.get(f"{API}/delays?airline=AA")
        assert response.status_code == 503
    error = json.loads(capsys.readouterr().err)
    assert error["event"] == "http.failed"
    assert error["execution_id"] == response.headers["X-Execution-ID"]
    assert error["route"] == "/api/v1/delays"
    assert error["status_code"] == 503
    assert error["duration_seconds"] >= 0


def test_failed_job_does_not_leak_into_next_execution(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("AEROFLOW_LOG_LEVEL", "INFO")
    with TestClient(create_app(data_root=tmp_path)) as client:
        bad, good = upload(client), upload(client, 8)
        (tmp_path / "bronze" / f"{bad}.raw").write_bytes(b"private-corruption")
        first = submit(client, [bad])
        second = submit(client, [good])
        failed_job = finish(client, first, "failed")
        assert failed_job["summary"]["alerts"] == ["failed"]
        assert failed_job["summary"]["input_rows"] is None
        store = Catalog(tmp_path).operations
        (attempt,) = store.stages(failed_job["execution_id"])
        assert attempt["error_type"] == "ValueError" and attempt["run_id"] is None
        assert attempt["status"] == "failed" and "private" not in str(attempt)
        finish(client, second)
    raw = capsys.readouterr().err
    assert (
        "Traceback" not in raw
        and "private" not in raw
        and "checksum mismatch" not in raw
    )
    events = [json.loads(line) for line in raw.splitlines()]
    failed = next(e for e in events if e["event"] == "job.failed")
    assert failed["job_id"] == first
    assert failed["error_type"] == "ValueError"
    completed = next(e for e in events if e["event"] == "job.completed")
    assert completed["job_id"] == second
    assert completed["execution_id"] != failed["execution_id"]
    assert any(
        e["event"] == "silver.failed" and e["job_id"] == first and "run_id" not in e
        for e in events
    )
