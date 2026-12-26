import csv
import json
from statistics import median

import pyarrow.parquet as pq
import pytest

from aeroflow.gold.prepare import Source, prepare_gold
from aeroflow.ingestion.local import ingest_local
from aeroflow.validation.profile import FLIGHT_COLUMNS
from aeroflow.validation.silver import build_silver
from scripts import benchmark_gold_incremental as bench


def source(root, name, months, *, extras=None, reverse=False):
    path = root / f"{name}.csv"
    header = (*FLIGHT_COLUMNS, "extra")
    with path.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=header[::-1] if reverse else header)
        writer.writeheader()
        for i, month in enumerate(months):
            writer.writerow(
                {
                    "FlightDate": f"2025-{month:02d}-01",
                    "Reporting_Airline": "XX",
                    "Flight_Number_Reporting_Airline": "123",
                    "Origin": "AAA",
                    "Dest": "BBB",
                    "OriginAirportID": "10135",
                    "DestAirportID": "16869",
                    "CRSDepTime": "0900",
                    "CRSArrTime": "1200",
                    "Cancelled": "0",
                    "Diverted": "0",
                    "extra": extras[i] if extras is not None else str(i),
                }
            )
    bronze = ingest_local(path, root / "bronze", "sample")
    return Source(bronze, build_silver(bronze, root / "silver"))


def test_year_and_late_sample_agree_with_gold(tmp_path):
    sources = [source(tmp_path, str(i), [i] * 6) for i in range(12, 0, -1)]
    gold = prepare_gold(sources, tmp_path / "gold")
    output = tmp_path / "report"
    bench.benchmark(gold, output, 2, 4)
    assert {p.name for p in output.iterdir()} == {
        "environment.json",
        "december.json",
        "late.json",
    }
    for filename, month, rebuilt, retained, excluded in (
        ("december", "2025-12", 6, 72, 0),
        ("late", "2025-01", 8, 50, 2),
    ):
        result = json.loads((output / f"{filename}.json").read_text())
        assert result["counts"]["retained"] == retained
        assert result["counts"]["excluded_exact_duplicates"] == excluded
        trials = result["trials"]
        assert [list(t) for t in trials] == [
            ["full", "incremental"],
            ["incremental", "full"],
        ]
        for pair in trials:
            full, update = pair["full"], pair["incremental"]
            assert len(full["rebuilt"]) == 12
            assert full["input_rows_rebuilt"] == retained + excluded
            assert update["rebuilt"] == [month]
            assert len(update["reused"]) == 11
            assert update["input_rows_rebuilt"] == rebuilt
            assert 0 < update["new_parquet_bytes"] < full["new_parquet_bytes"]
        assert result["median_paired_delta_seconds"] == median(
            pair["full"]["seconds"] - pair["incremental"]["seconds"] for pair in trials
        )
    with pytest.raises(FileExistsError):
        bench.benchmark(gold, output, 1, 4)


def test_lower_digest_replaces_winner_only_in_the_new_snapshot(tmp_path):
    a = source(tmp_path, "a", [1, 1], extras=["same", "a"])
    b = source(tmp_path, "b", [1, 1], extras=["same", "b"], reverse=True)
    late, original = sorted(
        map(bench.MonthlySource.inspect, [a, b]), key=lambda s: s.identity
    )
    feb = bench.MonthlySource.inspect(source(tmp_path, "feb", [2]))
    previous = bench.build([original, feb], tmp_path / "before")
    updated = bench.build([original, feb, late], tmp_path / "after", previous)
    jan = "2025-01"
    assert updated["2025-02"] is previous["2025-02"]
    assert updated[jan] is not previous[jan]
    gold = prepare_gold([a, b, feb.files], tmp_path / "reference")
    bench.compare_gold(updated, gold)
    for snapshot, expected in ((previous, original), (updated, late)):
        rows = pq.read_table(snapshot[jan].folder / "lineage.parquet").to_pylist()
        first = [r for r in rows if r["source_row"] == 1]
        assert sum(r["retained"] for r in first) == 1
        assert all(r["retained_source_sha256"] == expected.identity[0] for r in first)
    previous[jan].verify()
    (previous[jan].folder / "lineage.parquet").write_bytes(b"changed")
    with pytest.raises(ValueError, match="Partition changed"):
        previous[jan].verify()


def test_internal_copies_and_quarantine_use_exact_gold(tmp_path):
    files = source(tmp_path, "mixed", [1, 1, 13], extras=["a", "a", "invalid"])
    data = bench.MonthlySource.inspect(files)
    assert data.needs_exact
    result = bench.build([data], tmp_path / "parts")
    bench.compare_gold(result, prepare_gold([files], tmp_path / "gold"))
    counts = result["2025-01"].counts[files.bronze.stem]
    assert (
        counts["quarantine"]
        == counts["excluded_exact_duplicates"]
        == counts["retained"]
        == 1
    )


def test_rejects_ambiguous_month_and_incomplete_year(tmp_path):
    files = source(tmp_path, "mixed", [1, 2])
    with pytest.raises(ValueError, match="one calendar month"):
        bench.MonthlySource.inspect(files)
    jan, feb = source(tmp_path, "jan", [1]), source(tmp_path, "feb", [2])
    gold = prepare_gold([jan, feb], tmp_path / "gold")
    with pytest.raises(ValueError, match="twelve monthly"):
        bench.benchmark(gold, tmp_path / "invalid", 1, 2)
    assert not (tmp_path / "invalid").exists()
