import csv
import shutil

import pytest
from fastapi.testclient import TestClient

from aeroflow.api import create_app
from aeroflow.gold.quality import quality_report
from aeroflow.gold.query import summarize
from aeroflow.pipeline import run_pipeline
from aeroflow.validation.profile import FLIGHT_COLUMNS

API = "/api/v1"


def build_batch(root, month):
    source = root / f"{month}.csv"

    with source.open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(FLIGHT_COLUMNS)

        for day, (airline, delay) in enumerate(
            [("AA", "15"), ("BB", "60"), ("CC", "5"), ("DD", "")], start=1
        ):
            row = {
                "FlightDate": f"2026-{month:02d}-{day:02d}",
                "Reporting_Airline": airline,
                "Flight_Number_Reporting_Airline": "101",
                "Origin": "AAA",
                "OriginAirportID": "10",
                "Dest": "BBB",
                "DestAirportID": "20",
                "CRSDepTime": "0800",
                "CRSArrTime": "0900",
                "Cancelled": "0",
                "Diverted": "0",
                "DepDelay": delay,
            }
            writer.writerow([row.get(name, "") for name in FLIGHT_COLUMNS])

    return run_pipeline(source, root / "out", "API fixture").gold


@pytest.fixture(scope="module")
def batch(tmp_path_factory):
    return build_batch(tmp_path_factory.mktemp("api"), 7)


@pytest.fixture(scope="module")
def client(batch):
    with TestClient(create_app([batch])) as http:
        yield http


def test_liveness_docs_and_read_only_without_data(monkeypatch):
    monkeypatch.delenv("AEROFLOW_BATCH", raising=False)
    monkeypatch.delenv("AEROFLOW_DATA_ROOT", raising=False)

    with TestClient(create_app()) as http:
        assert http.get(f"{API}/health").json() == {"status": "ok"}
        assert http.get(f"{API}/batches").json() == []
        assert http.get(f"{API}/delays").status_code == 503
        assert http.post(f"{API}/routes").status_code == 405
        assert http.get("/docs").status_code == 200

        paths = http.get("/openapi.json").json()["paths"]

        assert len(paths) == 9
        assert f"{API}/executions" not in paths
        metrics = http.get(f"{API}/metrics").json()
        assert metrics["catalog"] is None
        assert any(row["5xx"] == 1 for row in metrics["http"])
        assert all(set(methods) == {"get"} for methods in paths.values())


def test_server_configuration(monkeypatch, batch):
    monkeypatch.delenv("AEROFLOW_DATA_ROOT", raising=False)
    monkeypatch.setenv("AEROFLOW_BATCH", str(batch))

    with TestClient(create_app()) as http:
        assert http.get(f"{API}/airlines").json()["batch_id"] == batch.name[:64]

    with pytest.raises(ValueError):
        create_app([batch, batch])

    with pytest.raises(ValueError):
        create_app([batch.parent])


def test_batch_and_quality_match_gold(client, batch):
    (info,) = client.get(f"{API}/batches").json()

    assert info["batch_id"] == batch.name[:64]
    assert info["counts"]["retained"] == 4
    assert info["source_count"] == 1
    assert str(batch.parent) not in str(info)
    assert client.get(f"{API}/quality").json() == {
        "batch_id": info["batch_id"],
        **quality_report(batch),
    }


def test_explicit_batch_selection(batch, tmp_path):
    other = build_batch(tmp_path, 8)

    with TestClient(create_app([batch, other])) as http:
        assert http.get(f"{API}/delays").status_code == 409
        assert http.get(f"{API}/quality?batch_id={'0' * 64}").status_code == 404

        page = http.get(
            f"{API}/delays?group_by=month&batch_id={other.name[:64]}"
        ).json()

        assert page["batch_id"] == other.name[:64]
        assert [row["month"] for row in page["items"]] == ["2026-08-01"]


@pytest.mark.parametrize("role", ["origin", "destination"])
def test_airport_role_matches_gold(client, batch, role):
    page = client.get(f"{API}/airports?airport_role={role}").json()

    assert page["items"] == summarize(batch, ("airport_id",), airport_role=role)


def test_filters_dates_and_empty_aggregates(client):
    filters = "airline=AA&origin_id=10&destination_id=20&start_date=2026-07-01&end_date=2026-07-01"
    (route,) = client.get(f"{API}/routes?{filters}").json()["items"]

    assert (route["origin_id"], route["destination_id"], route["records"]) == (
        10,
        20,
        1,
    )
    assert route["departure_delay_rate"] == 1

    for param in [
        "origin_id=20",
        "destination_id=10",
        "start_date=2026-08-01",
        "end_date=2026-06-30",
    ]:
        assert client.get(f"{API}/airlines?{param}").json()["items"] == []

    (empty,) = client.get(f"{API}/delays?airline=ZZ").json()["items"]

    assert empty["records"] == 0
    assert empty["arrival_delay_rate"] is None


def test_rank_before_pagination_including_ties_and_undefined_rates(client):
    url = f"{API}/rankings?group_by=airline&metric=departure_delay"

    assert [row["rank"] for row in client.get(url).json()["items"]] == [1, 1, 3, None]

    page = client.get(url + "&offset=2&limit=1&minimum_denominator=1").json()

    assert (page["total"], page["offset"], page["limit"]) == (3, 2, 1)

    (row,) = page["items"]

    assert row["airline"] == "CC"
    assert row["rank"] == 3
    assert client.get(url + "&offset=4").json()["items"] == []


@pytest.mark.parametrize(
    "query",
    [
        "airports",
        "airports?airport_role=both",
        "routes?limit=101",
        "routes?offset=-1",
        "airlines?batch_id=../../data",
        "airlines?path=other",
        "airlines?origin_id=0",
        "airlines?destination_id=9223372036854775808",
        "airlines?airline=%20",
        "quality?airline=AA",
        "delays?start_date=2026-02-30",
        "delays?start_date=0",
        "delays?end_date=2026-07-01T00:00:00",
        "delays?start_date=2026-07-02&end_date=2026-07-01",
        "delays?group_by=invalid",
        "rankings?group_by=airport&metric=cancellation",
        "rankings?group_by=route&airport_role=origin&metric=departure_delay",
        "rankings?group_by=airline&metric=foo",
        "rankings?group_by=route&metric=diversion&minimum_denominator=-1",
    ],
)
def test_invalid_queries(client, query):
    assert client.get(f"{API}/{query}").status_code == 422


def test_reverify_each_request_and_hide_paths(batch, tmp_path):
    copy = shutil.copytree(batch, tmp_path / batch.name)

    with TestClient(create_app([copy])) as http:
        assert http.get(f"{API}/airlines").status_code == 200

        (copy / "facts.parquet").write_bytes(b"broken")

        for endpoint in ["airlines", "quality", "batches"]:
            response = http.get(f"{API}/{endpoint}")

            assert response.status_code == 503
            assert response.json() == {
                "detail": "Gold batch is unavailable or failed verification"
            }


def test_directory_name_must_match_manifest(batch, tmp_path):
    copy = shutil.copytree(batch, tmp_path / ("0" * 64 + batch.name[64:]))

    with TestClient(create_app([copy])) as http:
        assert http.get(f"{API}/delays").status_code == 503
