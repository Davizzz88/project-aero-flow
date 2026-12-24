import csv
import json
from calendar import monthrange
from pathlib import Path

import pytest

from aeroflow.validation.profile import FLIGHT_COLUMNS
from scripts.benchmark_year import STEM, benchmark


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


def test_missing_calendar_day_preserves_audit_and_stops_queries(tmp_path):
    make_year(tmp_path, omit_leap_day=True)
    output = tmp_path / "results"
    with pytest.raises(ValueError, match="Incomplete calendar coverage"):
        benchmark(tmp_path, output, 2024, 1)
    assert (output / "audit.json").exists()
    assert not (output / "queries.json").exists()
