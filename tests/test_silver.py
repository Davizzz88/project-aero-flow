import csv
import json
import sqlite3
import subprocess
import sys
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest

from aeroflow.infrastructure.observability import listen
from aeroflow.ingestion.local import ingest_local
from aeroflow.validation import silver_index
from aeroflow.validation.flag_checks import assess_operation_flags
from aeroflow.validation.profile import FLIGHT_COLUMNS
from aeroflow.validation.silver import build_silver
from aeroflow.validation.silver_schema import validate_row


def row(**overrides):
    values: dict[str, str] = dict.fromkeys(FLIGHT_COLUMNS, "")
    values.update(
        {
            "FlightDate": "2026-08-01",
            "Reporting_Airline": "XX",
            "Flight_Number_Reporting_Airline": "123",
            "Origin": "ABC",
            "Dest": "XYZ",
            "OriginAirportID": "10135",
            "DestAirportID": "16869",
            "CRSDepTime": "2400",
            "CRSArrTime": "1300",
            "Cancelled": "0.00",
            "Diverted": "0.00",
        }
    )
    values.update(overrides)
    return values


def bronze_csv(tmp_path, rows, header=FLIGHT_COLUMNS):
    source = tmp_path / "input.csv"

    with source.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=header)
        writer.writeheader()
        writer.writerows(rows)

    return ingest_local(source, tmp_path / "bronze", "synthetic BTS fixture")


def test_airport_ids_are_typed_and_invalid_values_preserved_in_quarantine(tmp_path):
    valid = row(OriginAirportID=" 0010135 ", DestAirportID="9223372036854775807")
    invalid = row(OriginAirportID="0", DestAirportID="9223372036854775808")
    missing = row(OriginAirportID="", DestAirportID="1.0")
    source = bronze_csv(tmp_path, [valid, invalid, missing])
    batch = build_silver(source, tmp_path / "silver")

    accepted = pq.read_table(batch / "silver.parquet").to_pylist()
    rejected = pq.read_table(batch / "quarantine.parquet").to_pylist()

    assert len(accepted) == 1
    assert accepted[0]["OriginAirportID"] == 10135
    assert accepted[0]["DestAirportID"] == 2**63 - 1
    assert len(rejected) == 2

    for record in rejected:
        assert set(record["reasons"]) == {
            "OriginAirportID:missing_or_invalid_airport_id",
            "DestAirportID:missing_or_invalid_airport_id",
        }

    assert (
        json.loads(rejected[0]["raw_values_json"])["DestAirportID"]
        == "9223372036854775808"
    )
    assert json.loads(rejected[1]["raw_values_json"])["OriginAirportID"] == ""


def test_missing_airport_id_column_aborts_without_publishing(tmp_path):
    header = tuple(name for name in FLIGHT_COLUMNS if name != "OriginAirportID")
    source = bronze_csv(tmp_path, [], header=header)
    target = tmp_path / "silver"

    with pytest.raises(ValueError, match="OriginAirportID"):
        build_silver(source, target)

    assert not list(target.glob("*-v*"))


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("1", 1),
        (" 0001 ", 1),
        ("9223372036854775807", 2**63 - 1),
        ("", None),
        ("0000", None),
        ("-1", None),
        ("+1", None),
        ("1.0", None),
        ("1e2", None),
        ("١", None),
        ("9223372036854775808", None),
        ("9" * 5000, None),
    ],
)
def test_airport_id_validation_boundaries(value, expected):
    normalized, reasons = validate_row(row(OriginAirportID=value), 1, "a" * 64)

    assert normalized["OriginAirportID"] == expected
    assert ("OriginAirportID:missing_or_invalid_airport_id" in reasons) == (
        expected is None
    )


def test_new_contract_leaves_previous_silver_version_untouched(tmp_path):
    source = bronze_csv(tmp_path, [row()])
    target = tmp_path / "silver"
    old_batch = target / f"{source.stem}-v6"
    old_batch.mkdir(parents=True)
    (old_batch / "existing.txt").write_text("preserved", encoding="utf-8")

    result = build_silver(source, target)

    assert result.name == f"{source.stem}-v7"
    assert (old_batch / "existing.txt").read_text(encoding="utf-8") == "preserved"


def test_distinct_airport_ids_do_not_establish_a_unique_candidate_flight(tmp_path):
    source = bronze_csv(
        tmp_path,
        [row(OriginAirportID="10135"), row(OriginAirportID="10136")],
    )
    batch = build_silver(source, tmp_path / "silver", batch_size=1)
    records = pq.read_table(batch / "silver.parquet").to_pylist()

    assert [record["OriginAirportID"] for record in records] == [10135, 10136]
    assert records[0]["candidate_flight_key"] == records[1]["candidate_flight_key"]
    assert [record["is_candidate_key_repeated"] for record in records] == [False, True]
    assert not any(record["is_exact_duplicate"] for record in records)


def test_silver_reconciles_normal_cancelled_diverted_invalid_and_duplicates(tmp_path):
    normal = row(Tail_Number="N1", DepDelay="-8.00", ArrDelay="2")
    cancelled = row(Cancelled="1", Tail_Number="", DepTime="", ArrTime="")
    diverted = row(Diverted="1", DivReachedDest="1", ArrDelay="")
    invalid = row(Cancelled="", Diverted="2", Origin="")
    source = bronze_csv(tmp_path, [normal, cancelled, diverted, invalid, normal])
    result = build_silver(source, tmp_path / "silver", batch_size=2)
    manifest = json.loads((result / "manifest.json").read_text(encoding="utf-8"))

    assert manifest["counts"] == {
        "input": 5,
        "silver": 4,
        "quarantine": 1,
        "exact_duplicate_rows": 1,
        "candidate_key_eligible": 4,
        "candidate_key_repeated_rows": 3,
    }

    accepted = pq.read_table(result / "silver.parquet").to_pylist()
    rejected = pq.read_table(result / "quarantine.parquet").to_pylist()

    assert [record["source_row"] for record in accepted] == [1, 2, 3, 5]
    assert accepted[0]["CRSDepTime_minutes"] == 1440
    assert accepted[0]["DepDelay"] == -8.0
    assert accepted[1]["Tail_Number"] is None
    assert accepted[2]["Diverted"] == 1 and accepted[2]["ArrDelay"] is None
    assert accepted[-1]["is_exact_duplicate"] is True
    assert accepted[0]["candidate_flight_key"] == accepted[1]["candidate_flight_key"]
    assert accepted[0]["is_candidate_key_repeated"] is False
    assert accepted[1]["is_candidate_key_repeated"] is True
    assert rejected[0]["candidate_flight_key"] is None
    assert {
        "Origin:missing",
        "Cancelled:missing_or_invalid_flag",
        "Diverted:missing_or_invalid_flag",
    } <= set(rejected[0]["reasons"])
    assert json.loads(rejected[0]["raw_values_json"])["Diverted"] == "2"
    assert build_silver(source, tmp_path / "silver", batch_size=1) == result


@pytest.mark.parametrize("field", ["selected_columns", "candidate_key_eligible"])
def test_existing_silver_rejects_inconsistent_manifest(tmp_path, field):
    source = bronze_csv(tmp_path, [row()])
    batch = build_silver(source, tmp_path / "silver")
    path = batch / "manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    if field == "selected_columns":
        manifest[field] = []
    else:
        manifest["counts"][field] = 0
    path.write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.raises(ValueError, match="Silver"):
        build_silver(source, tmp_path / "silver")


def test_existing_silver_corruption_is_detected(tmp_path):
    source = bronze_csv(tmp_path, [row()])
    result = build_silver(source, tmp_path / "silver")
    (result / "silver.parquet").write_bytes(b"damaged")

    with pytest.raises(ValueError, match="checksum"):
        build_silver(source, tmp_path / "silver")


def test_bronze_content_changed_without_size_change_is_rejected(tmp_path):
    source = bronze_csv(tmp_path, [row()])
    content = source.read_bytes()
    source.write_bytes(bytes([content[0] ^ 1]) + content[1:])

    assert source.stat().st_size == len(content)

    with pytest.raises(ValueError, match="checksum mismatch"):
        build_silver(source, tmp_path / "silver")


def test_schema_drift_and_bronze_corruption_are_rejected_without_publication(tmp_path):
    source = bronze_csv(tmp_path, [], header=("FlightDate",))

    with pytest.raises(ValueError, match="missing required columns"):
        build_silver(source, tmp_path / "silver")

    assert not list((tmp_path / "silver").glob("*-v*"))

    source.write_bytes(b"corrupted")

    with pytest.raises(ValueError, match="metadata|checksum"):
        build_silver(source, tmp_path / "silver")


def test_publication_failure_does_not_expose_partial_result(tmp_path, monkeypatch):
    source = bronze_csv(tmp_path, [row()])
    target = tmp_path / "silver"

    def fail_rename(*args):
        raise OSError("simulated publication failure")

    monkeypatch.setattr("aeroflow.infrastructure.runs.os.rename", fail_rename)

    with pytest.raises(OSError, match="simulated publication"):
        build_silver(source, target)

    assert not list(target.glob("*-v*"))
    assert not list(target.glob(".silver-stage-*"))


def test_abrupt_interruption_never_publishes_partial_batch(tmp_path):
    source = bronze_csv(tmp_path, [row()])
    target = tmp_path / "silver"
    script = """
import os, sys
from pathlib import Path
from aeroflow.validation import silver
def crash(*args): os._exit(9)
os.rename = crash
silver.build_silver(Path(sys.argv[1]), Path(sys.argv[2]))
"""
    process = subprocess.run(
        [sys.executable, "-c", script, str(source), str(target)], check=False
    )

    assert process.returncode == 9
    assert not list(target.glob("*-v*"))

    unknown_stage = target / ".silver-stage-unknown"
    unknown_stage.mkdir()

    (unknown_stage / "keep.txt").write_text("keep", encoding="utf-8")

    assert build_silver(source, target).is_dir()
    assert list(target.glob(".silver-stage-*")) == [unknown_stage]
    assert (unknown_stage / "keep.txt").read_text(encoding="utf-8") == "keep"

    with sqlite3.connect(target / "ingestion_runs.sqlite3") as database:
        statuses = database.execute("SELECT status FROM runs ORDER BY rowid").fetchall()

    assert statuses == [("interrupted",), ("succeeded",)]


def test_interruption_after_publication_reuses_complete_batch(tmp_path):
    source = bronze_csv(tmp_path, [row()])
    target = tmp_path / "silver"
    script = """
import os, sys
from pathlib import Path
from aeroflow.validation import silver
real_rename = os.rename
def publish_then_crash(*args):
    real_rename(*args)
    os._exit(10)
os.rename = publish_then_crash
silver.build_silver(Path(sys.argv[1]), Path(sys.argv[2]))
"""
    process = subprocess.run(
        [sys.executable, "-c", script, str(source), str(target)], check=False
    )

    assert process.returncode == 10

    published = list(target.glob("*-v*"))

    assert len(published) == 1
    assert build_silver(source, target) == published[0]

    with sqlite3.connect(target / "ingestion_runs.sqlite3") as database:
        statuses = database.execute("SELECT status FROM runs ORDER BY rowid").fetchall()

    assert statuses == [("interrupted",), ("succeeded",)]


def test_batch_size_does_not_change_records_or_duplicate_classification(tmp_path):
    a = row(Tail_Number="N1")
    b = row(Tail_Number="N2", Cancelled="")
    source = bronze_csv(tmp_path, [a, b, a])
    one = build_silver(source, tmp_path / "silver_one", batch_size=1)
    many = build_silver(source, tmp_path / "silver_many", batch_size=100)

    for filename in ("silver.parquet", "quarantine.parquet"):
        assert (
            pq.read_table(one / filename).to_pylist()
            == pq.read_table(many / filename).to_pylist()
        )
    counts_one = json.loads((one / "manifest.json").read_text(encoding="utf-8"))[
        "counts"
    ]
    counts_many = json.loads((many / "manifest.json").read_text(encoding="utf-8"))[
        "counts"
    ]

    assert counts_one == counts_many


def test_header_only_file_produces_empty_valid_parquet(tmp_path):
    source = bronze_csv(tmp_path, [])
    result = build_silver(source, tmp_path / "silver")

    assert pq.read_table(result / "silver.parquet").num_rows == 0
    assert pq.read_table(result / "quarantine.parquet").num_rows == 0


def test_domain_issues_and_ambiguous_flags_have_multiple_reasons(tmp_path):
    invalid = row(
        FlightDate="not-a-date",
        CRSDepTime="2460",
        Diverted="1",
        Cancelled="1",
        ArrDelay="12",
        LateAircraftDelay="-1",
    )
    source = bronze_csv(tmp_path, [invalid])
    result = build_silver(source, tmp_path / "silver")
    rejected = pq.read_table(result / "quarantine.parquet").to_pylist()

    assert len(rejected) == 1
    assert set(rejected[0]["reasons"]) == {
        "FlightDate:missing_or_invalid_date",
        "CRSDepTime:invalid_time",
        "Cancelled_Diverted:requires_review",
        "ArrDelay:unexpected_for_diverted_flight",
        "LateAircraftDelay:negative",
    }


def test_iso_week_date_is_not_accepted_as_flight_date(tmp_path):
    source = bronze_csv(tmp_path, [row(FlightDate="2026-W01-1")])
    result = build_silver(source, tmp_path / "silver")
    rejected = pq.read_table(result / "quarantine.parquet").to_pylist()

    assert rejected[0]["reasons"] == ["FlightDate:missing_or_invalid_date"]


def test_underflowing_delay_is_quarantined_not_silently_rounded_to_zero(tmp_path):
    source = bronze_csv(tmp_path, [row(DepDelay="1e-999")])
    result = build_silver(source, tmp_path / "silver")
    rejected = pq.read_table(result / "quarantine.parquet").to_pylist()

    assert rejected[0]["reasons"] == ["DepDelay:invalid_number"]
    assert json.loads(rejected[0]["raw_values_json"])["DepDelay"] == "1e-999"


def test_scientific_notation_is_not_a_valid_bts_clock_time(tmp_path):
    source = bronze_csv(tmp_path, [row(CRSDepTime="1e2")])
    result = build_silver(source, tmp_path / "silver")
    rejected = pq.read_table(result / "quarantine.parquet").to_pylist()

    assert rejected[0]["reasons"] == ["CRSDepTime:invalid_time"]


def test_row_with_wrong_number_of_fields_is_preserved_in_quarantine(tmp_path):
    source = tmp_path / "malformed.csv"
    source.write_text(",".join(FLIGHT_COLUMNS) + "\nshort,row\n", encoding="utf-8")
    bronze = ingest_local(source, tmp_path / "bronze", "synthetic")
    result = build_silver(bronze, tmp_path / "silver")
    rejected = pq.read_table(result / "quarantine.parquet").to_pylist()

    assert rejected[0]["reasons"] == ["row:column_count_mismatch"]
    assert json.loads(rejected[0]["raw_values_json"])["values"] == ["short", "row"]


def test_invalid_csv_syntax_aborts_without_publishing(tmp_path):
    source = tmp_path / "invalid.csv"
    source.write_text(",".join(FLIGHT_COLUMNS) + '\n"unfinished\n', encoding="utf-8")
    bronze = ingest_local(source, tmp_path / "bronze", "synthetic")
    target = tmp_path / "silver"

    with pytest.raises(csv.Error):
        build_silver(bronze, target)

    assert not list(target.glob("*-v*"))
    assert not list(target.glob(".silver-stage-*"))


def test_duplicate_header_aborts_without_publishing(tmp_path):
    source = tmp_path / "duplicate-header.csv"
    source.write_text(
        "FlightDate,FlightDate\n2026-08-01,2026-08-01\n", encoding="utf-8"
    )
    bronze = ingest_local(source, tmp_path / "bronze", "synthetic")
    target = tmp_path / "silver"

    with pytest.raises(ValueError, match="duplicate column"):
        build_silver(bronze, target)

    assert not list(target.glob("*-v*"))


def test_quarantine_preserves_unselected_columns_from_source(tmp_path):
    header = (*FLIGHT_COLUMNS, "additional_source_field")
    invalid = row(Cancelled="")
    invalid["additional_source_field"] = "original,quoted value"
    source = bronze_csv(tmp_path, [invalid], header=header)
    result = build_silver(source, tmp_path / "silver")
    rejected = pq.read_table(result / "quarantine.parquet").to_pylist()
    raw = json.loads(rejected[0]["raw_values_json"])

    assert raw["additional_source_field"] == "original,quoted value"
    assert raw["Cancelled"] == ""


def test_corrected_source_creates_a_distinct_batch_without_changing_original(tmp_path):
    first = bronze_csv(tmp_path, [row(DepDelay="1")])
    first_batch = build_silver(first, tmp_path / "silver")
    corrected = bronze_csv(tmp_path, [row(DepDelay="2")])
    corrected_batch = build_silver(corrected, tmp_path / "silver")

    assert first_batch != corrected_batch
    assert (
        pq.read_table(first_batch / "silver.parquet").to_pylist()[0]["DepDelay"] == 1.0
    )
    assert (
        pq.read_table(corrected_batch / "silver.parquet").to_pylist()[0]["DepDelay"]
        == 2.0
    )


def test_candidate_key_collision_does_not_discard_distinct_flights(tmp_path):
    source = bronze_csv(tmp_path, [row(DepDelay="-8"), row(DepDelay="12")])
    batch = build_silver(source, tmp_path / "silver", batch_size=1)
    records = pq.read_table(batch / "silver.parquet").to_pylist()
    counts = json.loads((batch / "manifest.json").read_text(encoding="utf-8"))["counts"]

    assert len(records) == 2
    assert records[0]["candidate_flight_key"] == records[1]["candidate_flight_key"]
    assert [entry["is_candidate_key_repeated"] for entry in records] == [False, True]
    assert not any(entry["is_exact_duplicate"] for entry in records)
    assert counts["candidate_key_repeated_rows"] == 1
    assert counts["exact_duplicate_rows"] == 0


def test_profile_and_silver_agree_on_exact_flag_values():
    import pandas as pd

    values = ["0", "0.00", "1", "1.00", "1.00000000000000001", "1e-999", "", "invalid"]
    frame = pd.DataFrame({"Cancelled": values, "Diverted": ["0"] * len(values)})
    assessed = assess_operation_flags(frame)

    for position, value in enumerate(values):
        _, reasons = validate_row(row(Cancelled=value), position + 1, "a" * 64)
        has_flag_issue = "Cancelled:missing_or_invalid_flag" in reasons
        assert has_flag_issue == (
            assessed.iloc[position]["cancelled_flag_issue"] != "none"
        )


def test_default_writer_spills_only_at_a_block_boundary_and_keeps_both_keys(
    tmp_path, monkeypatch
):
    source = bronze_csv(
        tmp_path, [row(), row(Tail_Number="OTHER"), row(), row(ArrDelay="bad")]
    )
    readings = iter([100, 512])

    class Process:
        def memory_info(self):
            return SimpleNamespace(rss=next(readings) * 1024**2)

    events = []
    with monkeypatch.context() as patch:
        patch.setattr(silver_index.psutil, "Process", Process)
        with listen(lambda name, fields: events.append((name, fields))):
            batch = build_silver(source, tmp_path / "silver", batch_size=2)
    (spill,) = [fields for name, fields in events if name == "silver.index_spill"]
    assert (spill["reason"], spill["processed_rows"]) == ("rss", 2)
    assert not (batch / "duplicates.sqlite3").exists()
    accepted = pq.read_table(batch / "silver.parquet").to_pylist()
    rejected = pq.read_table(batch / "quarantine.parquet").to_pylist()
    assert [x["is_exact_duplicate"] for x in accepted] == [False, False, True]
    assert [x["is_candidate_key_repeated"] for x in accepted + rejected] == [
        False,
        True,
        True,
        True,
    ]
    assert rejected[0]["reasons"] == ["ArrDelay:invalid_number"]


def test_default_writer_keeps_small_indexes_in_memory(tmp_path, monkeypatch):
    source = bronze_csv(tmp_path, [row(), row()])

    def unexpected(*args):
        pytest.fail("Small sources should not open an on-disk index")

    monkeypatch.setattr(silver_index.SQLiteIndex, "__init__", unexpected)
    monkeypatch.setattr(
        silver_index.psutil.Process,
        "memory_info",
        lambda self: SimpleNamespace(rss=100),
    )
    batch = build_silver(source, tmp_path / "silver")
    assert pq.read_table(batch / "silver.parquet").num_rows == 2
