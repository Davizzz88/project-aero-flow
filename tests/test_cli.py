import csv
import json
import subprocess
import sys
from pathlib import Path

import pytest

from aeroflow.cli import main
from aeroflow.validation.profile import FLIGHT_COLUMNS


def write_csv(path, month, delay):
    row = {
        "FlightDate": f"2026-{month:02d}-01",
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
        "DepDelay": str(delay),
    }

    with path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(FLIGHT_COLUMNS)
        writer.writerow([row.get(name, "") for name in FLIGHT_COLUMNS])

    return str(path)


@pytest.fixture
def cli(capsys, monkeypatch):
    monkeypatch.delenv("AEROFLOW_BATCH", raising=False)

    def run(*args):
        assert main(list(args)) == 0

        captured = capsys.readouterr()

        assert not captured.err

        return json.loads(captured.out)

    return run


def test_stage_commands_and_pipeline_reuse_the_same_batch(cli, tmp_path):
    source = write_csv(tmp_path / "July flights.csv", 7, 15)
    output = ("--data-root", str(tmp_path / "output"))
    bronze = cli(
        "ingest", "--source", source, "--description", "July fixture", *output
    )["bronze"]

    assert (
        json.loads(Path(bronze).with_suffix(".json").read_bytes())["source_description"]
        == "July fixture"
    )

    silver = cli("silver", "--bronze", bronze, *output)["silver"]
    gold = cli("gold", "--pair", bronze, silver, *output)["gold"]
    result = cli("pipeline", "--source", source, *output)

    assert result == {"gold": gold, "sources": [{"bronze": bronze, "silver": silver}]}
    assert cli("audit", "--batch", gold)["total"]["retained"] == 1


def test_monthly_audit_filters_rank_and_benchmark(cli, tmp_path, monkeypatch):
    a = write_csv(tmp_path / "a.csv", 7, 15)
    b = write_csv(tmp_path / "b.csv", 8, 5)
    batch = cli(
        "pipeline",
        "--source",
        a,
        "--description",
        "July",
        "--source",
        b,
        "--description",
        "August",
        "--data-root",
        str(tmp_path / "data"),
    )["gold"]
    lookup = tmp_path / "lookup.csv"
    lookup.write_text("Code,Description\n10,Alpha\n20,Beta\n", encoding="cp1252")
    monkeypatch.setenv("AEROFLOW_BATCH", batch)
    report = cli(
        "audit",
        "--month",
        "2026-07",
        "--month",
        "2026-08",
        "--airport-lookup",
        str(lookup),
    )

    assert report["overall"]["departure_delay_rate"] == 0.5
    assert report["overall"]["arrival_delay_rate"] is None
    assert report["checks"][0]["month"] == "2026-07-01"

    ranked = cli(
        "report",
        "--group-by",
        "month",
        "--group-by",
        "airport_id",
        "--airport-role",
        "origin",
        "--rank",
        "departure_delay",
        "--minimum-denominator",
        "1",
        "--airline",
        "AA",
    )

    assert [(r["month"], r["airport_id"], r["rank"]) for r in ranked] == [
        ("2026-07-01", 10, 1),
        ("2026-08-01", 10, 2),
    ]

    (row,) = cli(
        "report",
        "--start-date",
        "2026-08-01",
        "--end-date",
        "2026-08-01",
        "--origin-id",
        "10",
        "--destination-id",
        "20",
    )

    assert row["records"] == 1 and row["departure_delay_rate"] == 0
    assert cli("report", "--group-by", "airline", "--airline", "ZZ") == []

    benchmark = cli("benchmark", "--group-by", "month", "--repeat", "2")

    assert benchmark["groups"] == 2
    assert len(benchmark["query_seconds"]) == 2
    assert benchmark["median_seconds"] >= 0


@pytest.mark.parametrize(
    "args",
    [
        ["report"],
        ["report", "--batch", "x", "--group-by", "airport_id"],
        ["report", "--batch", "x", "--minimum-denominator", "1"],
        [
            "report",
            "--batch",
            "x",
            "--start-date",
            "2026-08-02",
            "--end-date",
            "2026-08-01",
        ],
        ["audit", "--batch", "x", "--month", "2026-07"],
        ["audit", "--batch", "x", "--month", "2026-13", "--airport-lookup", "x"],
        ["benchmark", "--batch", "x", "--repeat", "0"],
        ["pipeline", "--source", "a", "--source", "b", "--description", "only one"],
    ],
)
def test_invalid_options_exit_before_processing(args, monkeypatch, capsys):
    monkeypatch.delenv("AEROFLOW_BATCH", raising=False)

    with pytest.raises(SystemExit) as error:
        main(args)

    assert error.value.code == 2

    captured = capsys.readouterr()

    assert captured.out == "" and "error:" in captured.err


def test_module_entrypoint_and_failure_output(tmp_path):
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "aeroflow",
            "report",
            "--batch",
            str(tmp_path / "missing"),
        ],
        text=True,
        capture_output=True,
        check=False,
    )

    assert result.returncode == 1
    assert not result.stdout
    assert "aeroflow:" in result.stderr and "Traceback" not in result.stderr
