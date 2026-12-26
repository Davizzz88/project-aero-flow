import csv
import json
import sqlite3
from contextlib import closing
from dataclasses import replace
from io import BytesIO
from statistics import median

import pyarrow.parquet as pq
import pytest

from aeroflow.gold import prepare
from aeroflow.gold.quality import quality_report
from aeroflow.gold.query import summarize
from aeroflow.pipeline import PipelineInput, run_pipeline_many
from aeroflow.validation.profile import FLIGHT_COLUMNS
from aeroflow.validation.silver import verify_silver
from scripts import benchmark_gold_combined as combined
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
    months = [month] * 6 if isinstance(month, int) else month
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=header[::-1] if reverse else header)
        writer.writeheader()
        for i, flight_month in enumerate(months):
            writer.writerow(
                {
                    "FlightDate": f"2025-{flight_month:02d}-01",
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


def test_combined_benchmark_rotates_order_and_reconciles_costs(tmp_path):
    inputs = [make_input(tmp_path / "one.csv", 1), make_input(tmp_path / "two.csv", 2)]
    batch = run_pipeline_many(inputs, tmp_path / "original").gold
    output = tmp_path / "results"
    combined.benchmark(batch, output, [12], [50], 3)
    assert {p.name for p in output.iterdir()} == {
        "environment.json",
        "rows-12-overlap-50.json",
    }
    data = json.loads((output / "rows-12-overlap-50.json").read_text())
    rounds = data["trials"]
    assert [list(t) for t in rounds] == [
        ["sqlite", "coverage", "combined"],
        ["coverage", "combined", "sqlite"],
        ["combined", "sqlite", "coverage"],
    ]
    for mode in combined.MODES:
        runs = [t[mode] for t in rounds]
        summary = data["medians"][mode]
        assert (
            summary["peak_rss_bytes"] == median(r["peak_rss_bytes"] for r in runs) > 0
        )
        assert summary["index"] == ("compact" if mode == "combined" else "sqlite")
        for trial in runs:
            m = trial["measurement"]
            assert m["retained"] == 9
            assert m["temporary_bytes"] >= m["storage_bytes"] > 0
            assert m["payload_comparisons"] == (3 if mode == "combined" else 0)
    assert data["paired_seconds_saved"]["coverage_minus_combined"] == median(
        t["coverage"]["measurement"]["wall_seconds"]
        - t["combined"]["measurement"]["wall_seconds"]
        for t in rounds
    )
    with pytest.raises(FileExistsError):
        combined.benchmark(batch, output, [12], [50], 1)


def build_with_index(monkeypatch, sources, root, index):
    # Exercise the real Gold writer with only its per-row lookup replaced.
    with (
        monkeypatch.context() as patch,
        closing(sqlite3.connect(":memory:")) as db,
        BytesIO() as payload,
    ):
        compact = bench.CompactIndex(db, payload) if index == "compact" else None

        def lookup(seen, record, values, indices):
            connection = {"direct": None, "compact": compact, "sqlite": seen}[index]
            return bench.lineage_record(connection, record, values, indices)

        patch.setattr(prepare, "_lineage_record", lookup)
        return prepare.prepare_gold(sources, root)


@pytest.mark.parametrize(
    ("left", "right", "duplicate", "prefix", "reason"),
    [
        ([1, 3, 13, 1], [2, 4], False, "row", "disjoint"),
        ([1, 1, 13], [2, 4], True, "row", "internal_duplicate"),
        ([1, 1], [1, 2], False, "other", "shared_date"),
        ([1, 1, 13], [1, 2], False, "row", "shared_date"),
    ],
)
def test_combined_paths_match_published_gold(
    tmp_path, monkeypatch, left, right, duplicate, prefix, reason
):
    inputs = [
        make_input(tmp_path / "first.csv", left, duplicate=duplicate),
        make_input(tmp_path / "second.csv", right, reverse=True, prefix=prefix),
    ]
    original = run_pipeline_many(inputs, tmp_path / "original")
    evidence = []
    for source in original.sources:
        digest = source.bronze.stem
        counts = verify_silver(source.silver, digest)["counts"]
        evidence.append(
            bench.SilverEvidence(
                source.silver / "silver.parquet",
                digest,
                counts["silver"],
                counts["exact_duplicate_rows"],
            )
        )
    decision = bench.check_coverage(evidence)
    assert decision.decision == reason
    for mode in ("coverage", "combined"):
        index = bench.index_for(mode, decision)
        actual = build_with_index(monkeypatch, original.sources, tmp_path / mode, index)

        assert actual.name == original.gold.name
        assert (
            prepare.verify_gold(actual)["source_counts"]
            == prepare.verify_gold(original.gold)["source_counts"]
        )
        for name in ("facts.parquet", "lineage.parquet", "quarantine.parquet"):
            assert pq.read_table(actual / name).equals(
                pq.read_table(original.gold / name)
            )
        assert quality_report(actual) == quality_report(original.gold)
        assert summarize(actual, ("month",)) == summarize(original.gold, ("month",))


def test_combined_interruption_preserves_previous_gold(tmp_path, monkeypatch):
    inputs = [
        make_input(tmp_path / "one.csv", 1),
        make_input(tmp_path / "two.csv", 1, reverse=True),
    ]
    baseline = run_pipeline_many(inputs, tmp_path / "original")
    prior = prepare.verify_gold(baseline.gold)
    output = tmp_path / "interrupted"
    find_or_add = bench.CompactIndex.find_or_add

    def interrupted(index, key, raw, source, row):
        if row == 2:
            raise OSError("Interrupted during indexing")
        return find_or_add(index, key, raw, source, row)

    monkeypatch.setattr(bench.CompactIndex, "find_or_add", interrupted)
    with pytest.raises(OSError, match="Interrupted during indexing"):
        build_with_index(monkeypatch, baseline.sources, output, "compact")
    assert not (output / baseline.gold.name).exists()
    assert not list(output.glob(f"{prepare.BATCH_STAGE}*"))
    assert prepare.verify_gold(baseline.gold) == prior


def test_incomplete_evidence_requires_exact_lookup():
    decision = bench.check_coverage([])
    assert bench.index_for("combined", decision) == "compact"
    assert bench.index_for("coverage", decision) == "sqlite"
    with pytest.raises(ValueError, match="Missing coverage"):
        bench.index_for("combined", None)


def test_combined_failure_does_not_publish_partial_measurements(tmp_path, monkeypatch):
    inputs = [make_input(tmp_path / "one.csv", 1), make_input(tmp_path / "two.csv", 2)]
    batch = run_pipeline_many(inputs, tmp_path / "original").gold
    output = tmp_path / "results"

    def interrupted(case, folder, repeat):
        (folder / "rows.bin").write_bytes(b"incomplete")
        raise OSError("Interrupted before publication")

    monkeypatch.setattr(combined, "compare", interrupted)
    with pytest.raises(OSError, match="Interrupted"):
        combined.benchmark(batch, output, [12], [50], 1)
    assert [p.name for p in output.iterdir()] == ["environment.json"]
    prepare.verify_gold(batch)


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


@pytest.mark.parametrize("mode", ["coverage", "combined"])
def test_shared_date_without_exact_copies_uses_index(tmp_path, mode):
    original = run_pipeline_many(
        [
            make_input(tmp_path / "first.csv", 1),
            make_input(tmp_path / "second.csv", 1, prefix="other"),
        ],
        tmp_path / "original",
    )
    case = bench.make_fixture(tmp_path, bench.verified_inputs(original.gold), 12, 0)
    evidence = bench.fixture_evidence(case, tmp_path)
    result = bench.measure(case, tmp_path, mode, evidence)
    assert result.coverage == bench.Coverage("shared_date", 1, 1)
    assert result.retained == 12
    assert result.sqlite_bytes > 0
    assert (result.payload_bytes > 0) == (mode == "combined")
    assert result.payload_comparisons == 0
    with pytest.raises(ValueError, match="match both"):
        bench.measure(case, tmp_path, mode, evidence[:1])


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
