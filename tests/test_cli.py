import csv
import json
import sqlite3
import subprocess
import sys
from contextlib import closing
from datetime import datetime
from pathlib import Path
from uuid import UUID

import pytest

from aeroflow.cli import main
from aeroflow.infrastructure.catalog import Catalog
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
    monkeypatch.delenv("AEROFLOW_LOG_LEVEL", raising=False)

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


def test_module_entrypoint_and_failure_output(tmp_path, monkeypatch):
    monkeypatch.delenv("AEROFLOW_LOG_LEVEL", raising=False)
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


def test_pipeline_logs_match_journals_and_distinguish_reuse(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.setenv("AEROFLOW_LOG_LEVEL", "info")
    source = tmp_path / "private-name.csv"
    write_csv(source, 7, 15)
    with source.open("a", encoding="utf-8") as stream:
        stream.write("private-row\n")

    executions = set()
    attempts = set()
    for reused in (False, True):
        assert (
            main(
                [
                    "pipeline",
                    "--source",
                    str(source),
                    "--data-root",
                    str(tmp_path),
                    "--description",
                    "private-description",
                ]
            )
            == 0
        )
        captured = capsys.readouterr()
        batch_id = Path(json.loads(captured.out)["gold"]).name[:64]
        assert "private-" not in captured.err and str(tmp_path) not in captured.err
        events = [json.loads(line) for line in captured.err.splitlines()]
        assert events[0]["event"] == "cli.started"
        assert events[-1]["event"] == "cli.completed"
        assert events[-1]["batch_id"] == batch_id
        assert "run_id" not in events[-1]
        (execution,) = {e["execution_id"] for e in events}
        executions.add(UUID(execution))
        for entry in events:
            assert (
                datetime.fromisoformat(entry["timestamp"]).utcoffset().total_seconds()
                == 0
            )
        completed = {
            e["stage"]: e
            for e in events
            if "stage" in e and e["event"].endswith(".completed")
        }
        assert set(completed) == {"bronze", "silver", "gold"}
        store = Catalog(tmp_path).operations
        (saved,) = store.history(execution_id=execution)
        assert saved["batch_id"] == batch_id
        assert [row["run_id"] for row in store.stages(execution)] == [
            completed[layer]["run_id"] for layer in ("bronze", "silver", "gold")
        ]
        assert completed["bronze"]["file_id"] == completed["silver"]["file_id"]
        assert completed["silver"]["input_rows"] == 2
        assert (
            completed["silver"]["accepted_rows"]
            == completed["gold"]["retained_rows"]
            == 1
        )
        assert (
            completed["silver"]["quarantine_rows"]
            == completed["gold"]["quarantine_rows"]
            == 1
        )
        assert completed["gold"]["batch_id"] == batch_id
        for stage, entry in completed.items():
            assert entry["reused"] is reused
            assert entry["duration_seconds"] >= 0
            attempts.add(entry["run_id"])
            with closing(
                sqlite3.connect(tmp_path / stage / "ingestion_runs.sqlite3")
            ) as db:
                assert db.execute(
                    "SELECT status FROM runs WHERE run_id=?", (entry["run_id"],)
                ).fetchone() == ("succeeded",)
    assert len(executions) == 2
    assert len(attempts) == 6


def test_structured_cli_failure_omits_path_and_exception_text(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.setenv("AEROFLOW_LOG_LEVEL", "ERROR")
    assert (
        main(
            [
                "pipeline",
                "--source",
                str(tmp_path / "missing-private.csv"),
                "--data-root",
                str(tmp_path),
            ]
        )
        == 1
    )
    captured = capsys.readouterr()
    assert not captured.out
    assert "missing-private" not in captured.err and "Traceback" not in captured.err
    events = [json.loads(line) for line in captured.err.splitlines()]
    assert [e["event"] for e in events] == [
        "bronze.failed",
        "pipeline.failed",
        "cli.failed",
    ]
    assert {e["level"] for e in events} == {"ERROR"}
    assert {e["error_type"] for e in events} == {"FileNotFoundError"}
    assert len({e["execution_id"] for e in events}) == 1
    assert "run_id" in events[0] and "run_id" not in events[-1]
