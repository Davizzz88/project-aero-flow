import csv
import json
import sqlite3
import subprocess
import sys
from contextlib import closing
from statistics import median

import pytest

from aeroflow.ingestion.local import ingest_local
from aeroflow.validation import silver
from aeroflow.validation.profile import FLIGHT_COLUMNS
from aeroflow.validation.silver import build_silver
from aeroflow.validation.silver_rows import minutes
from scripts import benchmark_silver as bench
from scripts import benchmark_silver_indexes as indexes
from scripts import benchmark_silver_variants as variants
from scripts import benchmark_silver_year as integrated
from scripts.silver_variants import arrow_minutes, transform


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


def test_every_index_matches_quarantine_and_duplicate_flags(sample, tmp_path):
    source, _ = sample
    output = tmp_path / "indexes"
    indexes.benchmark(source, output, 1)
    report = json.loads((output / "indexes.json").read_text())
    assert report["counts"]["candidate_key_eligible"] == 4
    assert list(report["medians"]) == list(indexes.MODES)
    assert report["medians"]["sets"]["temporary_bytes"] == 0
    assert report["medians"]["cache32"]["cache_kib"] == 32768
    assert report["medians"]["cache128"]["cache_kib"] == 131072
    assert list(output.iterdir()) == [output / "indexes.json"]
    with pytest.raises(FileExistsError):
        indexes.benchmark(source, output, 1)


@pytest.mark.parametrize("mode", indexes.MODES)
def test_index_mismatch_fails_closed(tmp_path, mode):
    path = tmp_path / "keys.bin"
    path.write_bytes(indexes.RECORD.pack(b"A" * 32, b"B" * 64, True, False))
    with pytest.raises(ValueError, match="flags differ"):
        indexes.trial(path, mode, 1)
    assert list(tmp_path.iterdir()) == [path]


@pytest.mark.parametrize("mode", variants.MODES)
def test_candidate_outputs_match_both_parquets(sample, tmp_path, mode):
    source, batch = sample
    case = variants.reference(source, tmp_path, None)
    before = (batch / "manifest.json").read_bytes()
    result = variants.run_one(case, mode, tmp_path)
    assert result["peak_rss_bytes"] > 0
    assert (batch / "manifest.json").read_bytes() == before
    wrong = case._replace(hashes={})
    with pytest.raises(ValueError, match="differ"):
        variants.run_one(wrong, mode, tmp_path)
    assert {p.name for p in tmp_path.iterdir()} == {"bronze", "silver", "sample.csv"}


def test_arrow_and_scalar_time_bounds():
    values = [f"{n:04}" for n in range(10000)] + [
        "",
        "0830.00",
        "9",
        " 0010",
        "０８００",
        "0130\n",
    ]
    assert arrow_minutes(values) == [minutes(v) for v in values]


def test_noncanonical_numbers_and_quarantine_match_reference(sample, tmp_path):
    source, _ = sample
    with source.open(encoding="utf-8-sig", newline="") as stream:
        original = next(csv.DictReader(stream))
    changes = [
        {"FlightDate": "20250702", "CRSDepTime": "2400", "DepDelay": "-0.00"},
        {"CRSDepTime": "0800.00", "ArrDelay": "1e-7", "Cancelled": "0.0"},
        {"CRSDepTime": "8", "ArrTime": "2360", "Tail_Number": 'á, "\n"'},
        {"CRSDepTime": "2401", "Origin": "", "Diverted": "1", "Cancelled": "1"},
        {
            "FlightDate": "2025-02-29",
            "OriginAirportID": "-1",
            "LateAircraftDelay": "-1",
        },
        {"DepDelay": "1e-999", "ArrDelay": "NaN", "Cancelled": "2"},
        {"DepTime": "", "DivReachedDest": "1.00", "Cancelled": "1"},
        {"DestAirportID": str(2**63), "Diverted": "1", "ArrDelay": "2"},
    ]
    header = list(reversed(FLIGHT_COLUMNS))
    block = tuple([dict(original, **change)[k] for k in header] for change in changes)
    baseline = list(
        transform(header, block, 17, source.stem, numeric="default", encoder=False)
    )
    for strategy in ("numeric", "arrow"):
        assert (
            list(
                transform(
                    header, block, 17, source.stem, numeric=strategy, encoder=True
                )
            )
            == baseline
        )


def test_parallel_files_are_independent_and_cleaned(sample, tmp_path):
    source, _ = sample
    second = tmp_path / "second.csv"
    second.write_bytes(source.read_bytes().replace(b"2025-07", b"2025-08"))
    other = ingest_local(second, tmp_path / "bronze", "second month")
    out = tmp_path / "experiments"
    with pytest.raises(ValueError, match="distinct"):
        variants.benchmark([source, source], out, ["fast"], [2], 1)
    variants.benchmark([source, other], out, ["fast"], [1, 2], 1, rows=4)
    report = json.loads((out / "summary.json").read_text())
    assert [s["counts"]["input"] for s in report["sources"]] == [4, 4]
    assert set(report["medians"]) == {"fast-1", "fast-2"}
    assert not any(p.is_dir() for p in out.iterdir())
    with pytest.raises(FileExistsError):
        variants.benchmark([source, other], out, ["fast"], [2], 1)


def test_fast_build_keeps_both_flags_across_row_groups(sample, tmp_path):
    source, _ = sample
    with source.open(encoding="utf-8-sig", newline="") as stream:
        header, first, rejected, distinct, *_ = csv.reader(stream)
    csv_path = tmp_path / "boundary.csv"
    with csv_path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(header)
        writer.writerow(first)
        writer.writerows([distinct] * 9999)
        writer.writerows([first, rejected, rejected])
    bronze = ingest_local(csv_path, tmp_path / "bronze", "row group boundary")
    build_silver(bronze, tmp_path / "silver")
    case = variants.reference(bronze, tmp_path, None)
    assert case.counts["quarantine"] == 2
    assert case.counts["exact_duplicate_rows"] == 10000
    assert case.counts["candidate_key_repeated_rows"] == 10002
    for mode in ("fast", "vector"):
        variants.run_one(case, mode, tmp_path)


def test_short_source_aborts_before_writing_summary(sample, tmp_path):
    source, _ = sample
    out = tmp_path / "incomplete"
    with pytest.raises(ValueError, match="exceeds available"):
        variants.benchmark([source], out, ["fast"], [1], 1, rows=7)
    assert not list(out.iterdir())


@pytest.mark.parametrize(
    ("limits", "reason"),
    [
        (integrated.Limits(), "none"),
        (integrated.Limits(rows=2), "rows"),
        (integrated.Limits(rss_mib=1), "rss"),
    ],
)
def test_integrated_spill_preserves_cross_block_flags_and_replay(
    sample, tmp_path, limits, reason
):
    source, _ = sample
    root = tmp_path / "experiment"
    original = silver._build_batch
    with integrated.experiment(root, limits) as builds:
        reference = build_silver(source, tmp_path / "control", batch_size=2)
        assert not builds
        batch = build_silver(source, root / "silver", batch_size=2)
        assert build_silver(source, root / "silver", batch_size=2) == batch
    assert silver._build_batch is original
    assert [b["spill_reason"] for b in builds] == [reason]
    expected, actual = [
        silver.verify_silver(path, source.stem) for path in (reference, batch)
    ]
    for manifest in (expected, actual):
        manifest.pop("created_at_utc")
    assert expected == actual
    assert sorted(p.name for p in batch.iterdir()) == [
        "manifest.json",
        "quarantine.parquet",
        "silver.parquet",
    ]


@pytest.mark.parametrize("after", [False, True])
def test_integrated_recovery_around_publication(sample, tmp_path, after):
    source, control = sample
    root = tmp_path / "interrupted"
    code = """
import os,sys
from pathlib import Path
from scripts import benchmark_silver_year as candidate
from aeroflow.validation.silver import build_silver
source,root=Path(sys.argv[1]),Path(sys.argv[2])
from aeroflow.validation import silver
publish=silver.publish_directory
def interrupt(stage,destination):
    if sys.argv[3]=="True":
        publish(stage,destination)
    os._exit(9)
silver.publish_directory=interrupt
with candidate.experiment(root,candidate.Limits()):
    build_silver(source,root/"silver")
"""
    result = subprocess.run(
        [sys.executable, "-c", code, str(source), str(root), str(after)], check=False
    )
    assert result.returncode == 9
    folder = root / "silver"
    assert (folder / control.name).exists() == after
    with integrated.experiment(root, integrated.Limits()) as builds:
        batch = build_silver(source, folder)
    assert len(builds) == int(not after)
    assert not list(folder.glob(".silver-stage-*"))
    with closing(sqlite3.connect(folder / "ingestion_runs.sqlite3")) as db:
        assert db.execute("SELECT status FROM runs ORDER BY rowid").fetchall() == [
            ("interrupted",),
            ("succeeded",),
        ]
    assert (
        silver.verify_silver(batch, source.stem)["artifacts_sha256"]
        == silver.verify_silver(control, source.stem)["artifacts_sha256"]
    )


def test_integrated_failure_after_spill_releases_database_and_restores_writer(
    sample, tmp_path, monkeypatch
):
    source, _ = sample
    root = tmp_path / "failure"
    original = silver._build_batch

    def fail(*args):
        raise OSError("Interrupted lookup")

    with monkeypatch.context() as changes:
        changes.setattr(indexes.SQLiteIndex, "check", fail)
        with (
            pytest.raises(OSError, match="Interrupted lookup"),
            integrated.experiment(root, integrated.Limits(rows=2)),
        ):
            build_silver(source, root / "silver", batch_size=2)
    assert silver._build_batch is original
    assert not any(p.is_dir() for p in (root / "silver").iterdir())
    with integrated.experiment(root, integrated.Limits(rows=2)):
        result = build_silver(source, root / "silver", batch_size=2)
    assert silver.verify_silver(result, source.stem)["counts"]["input"] == 6
    with closing(sqlite3.connect(root / "silver" / "ingestion_runs.sqlite3")) as db:
        assert db.execute("SELECT status FROM runs ORDER BY rowid").fetchall() == [
            ("failed",),
            ("succeeded",),
        ]


@pytest.mark.parametrize("limits", [{"rows": 0}, {"rss_mib": -1}])
def test_invalid_memory_limits_are_rejected(limits):
    with pytest.raises(ValueError, match="positive"):
        integrated.Limits(**limits)


def test_integrated_rejects_changes_before_publish(sample, tmp_path, monkeypatch):
    source, _ = sample
    root = tmp_path / "changed"
    writer = silver.write_rows

    def change_bronze(*args, **kwargs):
        counts = writer(*args, **kwargs)
        with source.open("ab") as stream:
            stream.write(b"changed\n")
        return counts

    monkeypatch.setattr(silver, "write_rows", change_bronze)
    with (
        integrated.experiment(root, integrated.Limits()) as builds,
        pytest.raises(ValueError, match="Bronze object changed"),
    ):
        build_silver(source, root / "silver")
    assert not builds
    assert not any(p.is_dir() for p in (root / "silver").iterdir())
