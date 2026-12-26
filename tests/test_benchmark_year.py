import csv
import json
from calendar import monthrange
from pathlib import Path

import pytest

from aeroflow.gold import prepare
from aeroflow.pipeline import run_pipeline_many
from aeroflow.validation.profile import FLIGHT_COLUMNS
from scripts import benchmark_year_combined as combined
from scripts.benchmark_gold_dedup import CompactIndex
from scripts.benchmark_year import STEM, benchmark, inputs_for_year
from scripts.compare_gold_years import compare


def make_year(directory: Path, *, omit_leap_day: bool = False) -> None:
    (directory / "airport-lookup").write_text(
        "Code,Description\n10,AAA\n20,BBB\n", encoding="utf-8"
    )
    for month in range(1, 13):
        path = directory / f"{STEM}(1987_present)_2024_{month}.csv"
        with path.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=FLIGHT_COLUMNS)
            writer.writeheader()
            for day in range(1, monthrange(2024, month)[1] + 1):
                if omit_leap_day and (month, day) == (2, 29):
                    continue
                writer.writerow(
                    {
                        "FlightDate": f"2024-{month:02d}-{day:02d}",
                        "Reporting_Airline": "AA",
                        "Flight_Number_Reporting_Airline": "101",
                        "Origin": "AAA",
                        "OriginAirportID": "10",
                        "Dest": "BBB",
                        "DestAirportID": "20",
                        "CRSDepTime": "0800",
                        "CRSArrTime": "0900",
                        "Cancelled": "0",
                        "Diverted": "0",
                        "DepDelay": "15",
                        "ArrDelay": "14",
                    }
                )


def test_annual_run_and_replay_preserve_batch(tmp_path):
    make_year(tmp_path)
    output = tmp_path / "results"
    benchmark(tmp_path, output, 2024, 2)

    def read(name):
        return json.loads((output / f"{name}.json").read_text(encoding="utf-8"))

    fresh, replay, audit = read("fresh"), read("replay"), read("audit")
    assert (
        fresh["execution"]["batch_id"]
        == replay["execution"]["batch_id"]
        == audit["batch_id"]
    )
    assert fresh["execution"]["summary"]["reused_stages"] == 0
    assert replay["execution"]["summary"]["reused_stages"] == 25
    assert fresh["samples"] > 0 and fresh["peak_rss_bytes"] > 0
    assert audit["overall"]["records"] == 366
    assert audit["overall"]["departure_delay_rate"] == 1
    assert audit["overall"]["arrival_delay_rate"] == 0
    assert read("queries")["month"]["groups"] == 12
    assert len(read("queries")["overall"]["seconds"]) == 2
    with pytest.raises(FileExistsError):
        benchmark(tmp_path, output, 2024, 2)
    assert read("fresh") == fresh


def test_annual_benchmark_requires_all_files_before_writing(tmp_path):
    output = tmp_path / "results"
    with pytest.raises(FileNotFoundError, match="2024_1.csv"):
        benchmark(tmp_path, output, 2024, 1)
    assert not output.exists()


def test_combined_year_matches_reference_and_restores_writer(tmp_path):
    make_year(tmp_path)
    reference, candidate = tmp_path / "reference", tmp_path / "candidate"
    original = prepare._prepare, prepare._lineage_record
    benchmark(tmp_path, reference, 2024, 1)
    combined.benchmark(tmp_path, candidate, 2024, 1)
    assert (prepare._prepare, prepare._lineage_record) == original
    report = compare(reference, candidate)
    assert report["counts"]["retained"] == 366
    assert report["strategy"]["index"] == "direct"
    assert report["strategy"]["coverage"]["distinct_dates"] == 366
    assert report["matching_groups"] == {
        "overall": 1,
        "month": 12,
        "airline": 1,
        "origin_id,destination_id": 1,
    }
    with pytest.raises(FileExistsError):
        combined.benchmark(tmp_path, reference, 2024, 1)
    with pytest.raises(ValueError, match="independent"):
        compare(reference, reference)

    audit = candidate / "audit.json"
    data = json.loads(audit.read_text())
    data["overall"]["records"] -= 1
    audit.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="audit"):
        compare(reference, candidate)
    replay = candidate / "replay.json"
    data = json.loads(replay.read_text())
    data["execution"]["stages"][-1]["reused"] = 0
    replay.write_text(json.dumps(data))
    with pytest.raises(ValueError, match="complete reuse"):
        compare(reference, candidate)


def test_combined_overlap_replay_and_cleanup_after_failure(tmp_path, monkeypatch):
    make_year(tmp_path)
    sources = inputs_for_year(tmp_path, 2024)[:2]
    first, second = (item.source for item in sources)
    with second.open("a", encoding="utf-8") as stream:
        stream.write(first.read_text().splitlines()[1] + "\n")
        stream.write("invalid,width\n")
    baseline = run_pipeline_many(sources, tmp_path / "reference")
    root = tmp_path / "candidate"
    original = prepare._prepare, prepare._lineage_record

    def interrupted(*args):
        raise OSError("Interrupted during compact lookup")

    with monkeypatch.context() as patch:
        patch.setattr(CompactIndex, "find_or_add", interrupted)
        with (
            pytest.raises(OSError, match="Interrupted"),
            combined.combined_gold(root / "gold"),
        ):
            run_pipeline_many(sources, root)
    assert (prepare._prepare, prepare._lineage_record) == original
    assert not any(path.is_dir() for path in (root / "gold").iterdir())

    with combined.combined_gold(root / "gold") as decisions:
        result = run_pipeline_many(sources, root)
        assert run_pipeline_many(sources, root).gold == result.gold
    assert len(decisions) == 1
    assert decisions[0]["index"] == "compact"
    assert decisions[0]["coverage"]["decision"] == "shared_date"
    assert decisions[0]["comparisons"] == 1
    assert decisions[0]["counts"]["quarantine"] == 1
    assert decisions[0]["counts"]["excluded_exact_duplicates"] == 1
    assert prepare.verify_gold(result.gold) == prepare.verify_gold(baseline.gold)
    assert [p for p in (root / "gold").iterdir() if p.is_dir()] == [result.gold]


def test_missing_calendar_day_preserves_audit_and_stops_queries(tmp_path):
    make_year(tmp_path, omit_leap_day=True)
    output = tmp_path / "results"
    with pytest.raises(ValueError, match="Incomplete calendar coverage"):
        benchmark(tmp_path, output, 2024, 1)
    assert (output / "audit.json").exists()
    assert not (output / "queries.json").exists()
