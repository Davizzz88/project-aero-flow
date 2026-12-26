import csv
import json
from statistics import median

import pytest

from aeroflow.ingestion.local import ingest_local
from aeroflow.validation.profile import FLIGHT_COLUMNS
from aeroflow.validation.silver import build_silver
from scripts import benchmark_silver as bench


@pytest.fixture
def sample(tmp_path):
    path = tmp_path / "sample.csv"
    row = {
        "FlightDate": "2025-07-01",
        "Reporting_Airline": "AA",
        "Flight_Number_Reporting_Airline": "101",
        "Origin": "AAA",
        "Dest": "BBB",
        "OriginAirportID": "10",
        "DestAirportID": "20",
        "CRSDepTime": "0800",
        "CRSArrTime": "0900",
        "Cancelled": "0",
        "Diverted": "0",
    }
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=FLIGHT_COLUMNS)
        writer.writeheader()
        writer.writerow(row)
        writer.writerow(dict(row, ArrDelay="bad"))
        writer.writerow(dict(row, Tail_Number="different"))
        writer.writerow(row)
        writer.writerow(dict(row, Origin=""))
        stream.write("missing,width\n")
    source = ingest_local(path, tmp_path / "bronze", "Silver diagnostic")
    batch = build_silver(source, tmp_path / "silver")
    return source, batch


def test_rebuild_and_rotate_sqlite_indexes(sample, tmp_path, monkeypatch):
    source, batch = sample
    manifest = (batch / "manifest.json").read_bytes()
    out = tmp_path / "results"
    monkeypatch.setattr(bench, "WINDOW", 4)
    bench.benchmark(source, out, 4, profile=True, prepare_repeat=3)
    prep = json.loads((out / "preparation.json").read_text())
    assert len(prep["rounds"]) == 3
    assert prep["median_seconds"]["validate_row"] == median(
        t["validate_row"] for t in prep["rounds"]
    )
    data = json.loads((out / "indexes.json").read_text())
    assert data["source_sha256"] == source.stem
    assert data["counts"] == {
        "input": 6,
        "silver": 3,
        "quarantine": 3,
        "candidate_key_eligible": 4,
        "exact_duplicate_rows": 1,
        "candidate_key_repeated_rows": 3,
    }
    assert (
        json.loads((out / "profile.json").read_text())["manifest"]["counts"]
        == data["counts"]
    )
    assert (
        json.loads((out / "standalone.json").read_text())["manifest"]
        == json.loads((out / "profile.json").read_text())["manifest"]
    )
    assert (out / "silver.prof").stat().st_size > 0
    assert (batch / "manifest.json").read_bytes() == manifest
    assert not any(p.is_dir() for p in out.iterdir())
    rounds = data["rounds"]
    assert [next(iter(r)) for r in rounds] == list(bench.MODES)
    for trial in rounds:
        assert trial["control"]["database_bytes"] == 0
        for mode in bench.MODES:
            m = trial[mode]
            assert len(m["window_seconds"]) == 2
            assert sum(m["window_seconds"]) == pytest.approx(m["wall_seconds"])
            if mode != "control":
                assert m["database_bytes"] > 0
    assert data["paired_seconds"]["both_minus_candidate"] == median(
        r["both"]["wall_seconds"] - r["candidate"]["wall_seconds"] for r in rounds
    )
    with pytest.raises(FileExistsError):
        bench.benchmark(source, out, 1)


def test_replay_keeps_original_order_and_quarantine_flags(sample):
    keys, times = bench.load_keys(*sample)
    assert [k.duplicate for k in keys] == [False, False, False, True, False, False]
    assert [k.repeated for k in keys] == [False, True, True, True, None, None]
    assert keys[0].digest == keys[3].digest != keys[2].digest
    assert keys[0].candidate == keys[2].candidate
    assert all(t >= 0 for t in times.values())


@pytest.mark.parametrize("field", ["duplicate", "repeated"])
def test_wrong_flag_aborts_and_removes_scratch(sample, tmp_path, field):
    keys, _ = bench.load_keys(*sample)
    keys[0] = keys[0]._replace(**{field: True})
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    with pytest.raises(ValueError, match="flag mismatch at row 1"):
        bench.measure(keys, "both", scratch)
    assert not list(scratch.iterdir())


def test_rejects_unverified_inputs_and_invalid_rounds(sample, tmp_path):
    source, batch = sample
    out = tmp_path / "results"
    with pytest.raises(ValueError, match="at least one"):
        bench.benchmark(source, out, 0)
    (batch / "silver.parquet").write_bytes(b"damaged")
    with pytest.raises(ValueError, match="checksum mismatch"):
        bench.benchmark(source, out, 1)
    assert not out.exists()
