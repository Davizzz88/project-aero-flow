import csv
import io
import json
import shutil
import sqlite3
import time
from contextlib import closing
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from aeroflow.api import create_app
from aeroflow.cli import main
from aeroflow.infrastructure.catalog import Catalog
from aeroflow.jobs import worker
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


def test_pending_recovery_and_single_worker(tmp_path):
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
