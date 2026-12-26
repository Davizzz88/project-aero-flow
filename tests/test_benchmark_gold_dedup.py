import csv
import json
import sqlite3
from contextlib import closing
from dataclasses import replace
from io import BytesIO
from statistics import median

import pyarrow.parquet as pq
import pytest

from aeroflow.pipeline import PipelineInput, run_pipeline_many
from aeroflow.validation.profile import FLIGHT_COLUMNS
from scripts import benchmark_gold_dedup as bench


@pytest.mark.parametrize("compact", [False, True])
def test_paired_measurements_and_cleanup(tmp_path, compact):
    output = tmp_path / "results"
    overlaps = [0, 1, 10, 50, 100]
    bench.benchmark(None, output, [200], overlaps, 2, compact=compact)
    modes = ["sqlite", "compact"] if compact else ["control", "sqlite"]

    assert len(list(output.iterdir())) == len(overlaps) + 1
    for percent in overlaps:
        path = output / f"rows-200-overlap-{percent}.json"
        result = json.loads(path.read_text(encoding="utf-8"))
        assert result["shared_rows"] == percent
        assert result["excluded_fraction"] == percent / 200
        assert len(set(result["source_sha256"])) == 2
        trials = result["trials"]
        assert [list(pair) for pair in trials] == [modes, modes[::-1]]
        deltas = []
        for pair in trials:
            sqlite = pair["sqlite"]
            assert sqlite["retained"] == 200 - percent
            assert sqlite["storage_bytes"] == sqlite["sqlite_bytes"] > 0
            if compact:
                other = pair["compact"]
                assert other["retained"] == sqlite["retained"]
                assert other["payload_comparisons"] == percent
                assert (other["payload_read_bytes"] > 0) == (percent > 0)
                assert other["payload_bytes"] > 0
                assert (
                    other["storage_bytes"]
                    == other["sqlite_bytes"] + other["payload_bytes"]
                )
            else:
                other = pair["control"]
                assert other["retained"] == 200
                assert other["storage_bytes"] == 0
            deltas.append(sqlite["wall_seconds"] - other["wall_seconds"])
        assert result["median_paired_delta_seconds"] == median(deltas)
    with pytest.raises(FileExistsError):
        bench.benchmark(None, output, [200], [0], 1)


def test_compact_index_confirms_each_candidate_and_preserves_first_source():
    with closing(sqlite3.connect(":memory:")) as db, BytesIO() as payload:
        index = bench.CompactIndex(db, payload)
        key = b"same key for different rows"
        first, second, third = '["café"]', '["cafe"]', '["cafe "]'
        assert index.find_or_add(key, first, "A", 1) is None
        assert index.find_or_add(key, second, "A", 2) is None
        assert index.find_or_add(key, first, "B", 3) == ("A", 1)
        assert index.find_or_add(b"other", third, "B", 4) is None
        assert index.find_or_add(key, second, "B", 5) == ("A", 2)
        assert payload.getvalue() == (first + second + third).encode()


def test_compact_index_rejects_truncated_candidate():
    with closing(sqlite3.connect(":memory:")) as db, BytesIO() as payload:
        index = bench.CompactIndex(db, payload)
        index.find_or_add(b"key", '["a"]', "A", 1)
        payload.truncate(2)
        with pytest.raises(ValueError, match="Truncated"):
            index.find_or_add(b"key", '["a"]', "B", 1)


def test_shared_index_key_does_not_change_lineage(tmp_path, monkeypatch):
    find_or_add = bench.CompactIndex.find_or_add

    def use_one_key(index, digest, raw, source, row):
        return find_or_add(index, b"one bucket", raw, source, row)

    monkeypatch.setattr(bench.CompactIndex, "find_or_add", use_one_key)
    case = bench.make_fixture(tmp_path, [], 20, 50)
    result = bench.measure(case, tmp_path, "compact")
    assert result.retained == 15
    assert result.payload_comparisons > case.copies


def make_input(path, month, reverse=False, *, prefix="row", duplicate=False):
    header = (*FLIGHT_COLUMNS, "extra")
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=header[::-1] if reverse else header)
        writer.writeheader()
        for i in range(6):
            writer.writerow(
                {
                    "FlightDate": f"2025-{month:02d}-01",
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
                    "extra": f'{prefix} {0 if duplicate else i}, "quoted" \n ç',
                }
            )
    return PipelineInput(path, "sample")


@pytest.mark.parametrize("compact", [False, True])
def test_fixture_winners_agree_with_independent_gold_build(tmp_path, compact):
    inputs = [
        make_input(tmp_path / "first.csv", 1),
        make_input(tmp_path / "second.csv", 2, reverse=True),
    ]
    original = run_pipeline_many(inputs, tmp_path / "original")
    output = tmp_path / "results"
    bench.benchmark(original.gold, output, [12], [50], 1, compact=compact)
    report = json.loads(
        (output / "rows-12-overlap-50.json").read_text(encoding="utf-8")
    )
    paths = bench.verified_inputs(original.gold)
    fixture = bench.make_fixture(tmp_path, paths, 12, 50)
    assert report["source_sha256"] == [fixture.left_id, fixture.right_id]
    derived = run_pipeline_many(
        [PipelineInput(fixture.right, "B"), PipelineInput(fixture.left, "A")],
        tmp_path / "derived",
    )
    rows = pq.read_table(derived.gold / "lineage.parquet").to_pylist()
    assert len(rows) == 12
    assert sum(row["retained"] for row in rows) == 9
    assert report["trials"][0]["sqlite"]["retained"] == 9
    if compact:
        assert report["trials"][0]["compact"]["retained"] == 9
    for row in rows:
        assert fixture.winner(row["source_sha256"], row["source_row"]) == (
            row["retained_source_sha256"],
            row["retained_source_row"],
        )
    with pytest.raises(ValueError, match="excluded duplicates"):
        bench.verified_inputs(derived.gold)
    with pytest.raises(ValueError, match="Insufficient rows"):
        bench.benchmark(original.gold, tmp_path / "large", [14], [0], 1)
    assert [p.name for p in (tmp_path / "large").iterdir()] == ["environment.json"]


def test_coverage_compares_the_same_fixtures_and_cleans_up(tmp_path):
    original = run_pipeline_many(
        [make_input(tmp_path / "a.csv", 1), make_input(tmp_path / "b.csv", 2)],
        tmp_path / "original",
    )
    output = tmp_path / "coverage"
    bench.benchmark(original.gold, output, [12], [0, 50, 100], 2, coverage=True)
    assert len(list(output.iterdir())) == 5
    summary = json.loads((output / "batch-coverage.json").read_text())
    assert summary["decision"] == "disjoint"
    assert summary["source_pairs"] == 1
    assert summary["distinct_dates"] == 2
    assert summary["median_seconds"] == median(summary["seconds"])
    for percent in (0, 50, 100):
        result = json.loads((output / f"rows-12-overlap-{percent}.json").read_text())
        pairs = result["trials"]
        assert [list(t) for t in pairs] == [
            ["sqlite", "coverage"],
            ["coverage", "sqlite"],
        ]
        for pair in pairs:
            current, candidate = pair["sqlite"], pair["coverage"]
            assert (
                current["retained"] == candidate["retained"] == 12 - 6 * percent // 100
            )
            assert candidate["coverage"]["decision"] == (
                "shared_date" if percent else "disjoint"
            )
            assert candidate["storage_bytes"] == (
                current["storage_bytes"] if percent else 0
            )
            assert candidate["coverage_seconds"] <= candidate["wall_seconds"]
        assert result["median_paired_delta_seconds"] == median(
            t["sqlite"]["wall_seconds"] - t["coverage"]["wall_seconds"] for t in pairs
        )


def test_shared_date_without_exact_copies_uses_sqlite(tmp_path):
    original = run_pipeline_many(
        [
            make_input(tmp_path / "first.csv", 1),
            make_input(tmp_path / "second.csv", 1, prefix="other"),
        ],
        tmp_path / "original",
    )
    case = bench.make_fixture(tmp_path, bench.verified_inputs(original.gold), 12, 0)
    evidence = bench.fixture_evidence(case, tmp_path)
    result = bench.measure(case, tmp_path, "coverage", evidence)
    assert result.coverage == bench.Coverage("shared_date", 1, 1)
    assert result.retained == 12
    assert result.sqlite_bytes > 0
    with pytest.raises(ValueError, match="match both"):
        bench.measure(case, tmp_path, "coverage", evidence[:1])


def test_disjoint_dates_with_internal_copies_require_full_matching(tmp_path):
    original = run_pipeline_many(
        [
            make_input(tmp_path / "a.csv", 1, duplicate=True),
            make_input(tmp_path / "b.csv", 2),
        ],
        tmp_path / "original",
    )
    evidence = [
        bench.SilverEvidence.verified(s.silver, s.bronze.stem, 6)
        for s in original.sources
    ]
    assert bench.check_coverage(evidence) == bench.Coverage("internal_duplicate", 2, 0)
    # Even a misleading zero in the manifest cannot override the Parquet flags.
    assert (
        bench.check_coverage([replace(s, duplicates=0) for s in evidence]).decision
        == "internal_duplicate"
    )
    assert bench.check_coverage([replace(evidence[0], rows=7)]).decision == "incomplete"
    assert bench.check_coverage([]).decision == "incomplete"


def test_coverage_rejects_corrupt_silver_before_measurement(tmp_path):
    original = run_pipeline_many(
        [make_input(tmp_path / "a.csv", 1), make_input(tmp_path / "b.csv", 2)],
        tmp_path / "original",
    )
    source = original.sources[0]
    with pytest.raises(ValueError, match="differ from the Gold batch"):
        bench.SilverEvidence.verified(source.silver, source.bronze.stem, 6, {})
    (source.silver / "silver.parquet").write_bytes(b"changed")
    with pytest.raises(ValueError, match="checksum mismatch"):
        bench.benchmark(
            original.gold, tmp_path / "invalid", [12], [0], 1, coverage=True
        )
    assert not (tmp_path / "invalid").exists()


def test_corrupt_bronze_fails_before_measurement(tmp_path):
    inputs = [make_input(tmp_path / "a.csv", 1), make_input(tmp_path / "b.csv", 2)]
    original = run_pipeline_many(inputs, tmp_path / "original")
    original.sources[0].bronze.write_bytes(b"modified source")
    with pytest.raises(ValueError, match="Bronze"):
        bench.benchmark(original.gold, tmp_path / "invalid", [12], [50], 1)
    assert not (tmp_path / "invalid").exists()


def test_incorrect_lineage_fails_even_with_correct_totals(tmp_path, monkeypatch):
    original = bench._lineage_record

    def wrong_winner(*args):
        row = original(*args)
        if not row["retained"]:
            row["retained_source_row"] = 0
        return row

    monkeypatch.setattr(bench, "_lineage_record", wrong_winner)
    output = tmp_path / "results"
    with pytest.raises(ValueError, match="Incorrect lineage"):
        bench.benchmark(None, output, [20], [50], 1)
    assert [p.name for p in output.iterdir()] == ["environment.json"]


@pytest.mark.parametrize(
    ("rows", "overlaps", "repeat"),
    [
        ([1], [0], 1),
        ([10], [101], 1),
        ([10], [1], 1),
        ([10], [0, 0], 1),
        ([10], [0], 0),
    ],
)
def test_invalid_scenarios_do_not_create_output(tmp_path, rows, overlaps, repeat):
    output = tmp_path / "results"
    with pytest.raises(ValueError):
        bench.benchmark(None, output, rows, overlaps, repeat)
    assert not output.exists()
