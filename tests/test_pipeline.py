import csv
from datetime import date

import pytest

from aeroflow.gold import audit
from aeroflow.gold.audit import audit_months
from aeroflow.gold.quality import quality_report
from aeroflow.gold.query import rank_metrics, summarize
from aeroflow.gold.results import QualityCounts, RankedRow, SummaryRow
from aeroflow.gold.session import GoldSession
from aeroflow.infrastructure.catalog import Catalog
from aeroflow.infrastructure.checksum import calculate_sha256
from aeroflow.ingestion.bronze import verify_bronze
from aeroflow.pipeline import PipelineInput, run_pipeline, run_pipeline_many
from aeroflow.validation.profile import FLIGHT_COLUMNS
from aeroflow.validation.silver import verify_silver

MONTHS = [date(2026, month, 1) for month in (7, 8, 9)]


def flight(month, number, **changes):
    return {
        "FlightDate": f"2026-{month:02d}-01",
        "Reporting_Airline": "XY",
        "Flight_Number_Reporting_Airline": str(number),
        "Origin": "AAA",
        "Dest": "BBB",
        "OriginAirportID": "10",
        "DestAirportID": "20",
        "CRSDepTime": "0900",
        "CRSArrTime": "1000",
        "Cancelled": "0",
        "Diverted": "0",
        "DepDelay": "0",
        "ArrDelay": "0",
        **changes,
    }


def write_source(path, rows, columns=FLIGHT_COLUMNS):
    with path.open("w", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)

    return PipelineInput(path, "Synthetic " + path.name)


def airport_ids(tmp_path):
    path = tmp_path / "airports.csv"
    path.write_text("Code,Description\n10,Alpha\n20,Beta\n", encoding="cp1252")

    return path


def test_history_separates_new_work_from_verified_reuse(tmp_path):
    source = write_source(
        tmp_path / "private.csv", [flight(7, 1), flight(7, 2, OriginAirportID="")]
    )
    root = tmp_path / "data"
    for _ in range(2):
        batch = run_pipeline_many([source], root)
    store = Catalog(root).operations
    repeated, original = store.history()
    assert repeated["execution_id"] != original["execution_id"]
    assert repeated["batch_id"] == original["batch_id"] == batch.batch_id
    for item in [original, repeated]:
        assert item["duration_seconds"] > 0 and item["status"] == "succeeded"
        stages = store.stages(item["execution_id"])
        assert [s["stage"] for s in stages] == ["bronze", "silver", "gold"]
        assert all(s["run_id"] and s["duration_seconds"] > 0 for s in stages)
        assert all(s["reused"] == (item == repeated) for s in stages)
        assert stages[0]["input_bytes"] == source.source.stat().st_size
        assert stages[2]["retained_rows"] == 1
        assert "private" not in str(stages)
    fresh, cached = [s for s in store.metrics()["stages"] if s["stage"] == "silver"]
    assert fresh["input_rows"] == cached["input_rows"] == 2
    assert fresh["quarantine_rate"] == 0.5 and fresh["rows_per_second"] > 0
    assert cached["rows_per_second"] is None


def test_single_csv_and_repeated_selection_reuse_verified_data(tmp_path):
    source = write_source(tmp_path / "flights.csv", [flight(7, 1)])
    root = tmp_path / "data"
    result = run_pipeline(source.source, root, source.description)

    assert result.bronze.stem == calculate_sha256(source.source)

    manifest = verify_silver(result.silver, verify_bronze(result.bronze))

    assert manifest["counts"]["silver"] == 1
    assert result.gold == run_pipeline_many([source], root).gold

    twice = run_pipeline_many([source, source], root)
    total = quality_report(twice.gold)["total"]

    assert total["input"] == 1
    assert total["selected_copies"] == 2


def test_three_months_overlap_quarantine_and_weighted_rates(tmp_path):
    shared = flight(8, 2, ArrDelay="15")
    july = write_source(tmp_path / "a.csv", [flight(7, 1, DepDelay="15"), shared])
    august = write_source(
        tmp_path / "b.csv",
        [
            shared,
            flight(8, 3),
            flight(8, 4, DepDelay=""),
            flight(8, 5, OriginAirportID=""),
        ],
        tuple(reversed(FLIGHT_COLUMNS)),
    )
    september = write_source(
        tmp_path / "c.csv",
        [flight(9, 6, Cancelled="1", DepDelay="20", ArrDelay="", DestAirportID="30")],
    )
    root = tmp_path / "data"
    selected = [september, july, august]
    result = run_pipeline_many(selected, root)

    assert result.gold == run_pipeline_many(selected[::-1], root).gold
    assert len(result.sources) == 3

    report = audit_months(result.gold, MONTHS, airport_ids(tmp_path))

    assert [row["departure_delay_rate"] for row in report.months] == [1.0, 0.0, None]
    assert report.overall["departure_delay_rate"] == pytest.approx(1 / 3)
    assert report.overall["arrival_delay_rate"] == 0.25
    assert report.overall["departure_missing"] == 1
    assert report.overall["exact_duplicates_excluded"] == 1
    assert report.quality["total"]["quarantine"] == 1
    assert report.quality["total"]["retained"] == 5
    assert report.checks[2].unknown_destination_ids == (30,)
    assert report.checks[2].cancelled_without_code == 1
    assert report.checks[2].cancelled_with_departure_delay == 1
    assert report.checks[0].unknown_origin_ids == ()

    subset = run_pipeline_many([july], root)

    assert summarize(subset.gold, ())[0]["records"] == 2


def test_monthly_review_keeps_findings_separate_from_acceptance(tmp_path):
    source = write_source(
        tmp_path / "a.csv",
        [
            flight(
                7, 1, OriginAirportID="99", CancellationCode="A", DivReachedDest="1"
            ),
            flight(7, 2, Diverted="1", ArrDelay="", DivReachedDest="0"),
        ],
    )
    batch = run_pipeline_many([source], tmp_path / "data").gold
    report = audit_months(batch, MONTHS[:1], airport_ids(tmp_path))

    assert report.overall["records"] == 2
    assert report.overall["arrival_denominator"] == 1

    check = report.checks[0]

    assert check.unknown_origin_ids == (99,)
    assert check.code_without_cancellation == 1
    assert check.diversion_outcome_without_diversion == 1
    assert check.days_observed == 1


def test_batch_failure_preserves_previous_stages_for_retry(tmp_path):
    root = tmp_path / "data"
    a = write_source(tmp_path / "a.csv", [flight(7, 1)])
    b = write_source(tmp_path / "b.csv", [flight(8, 2)], (*FLIGHT_COLUMNS, "other"))

    with pytest.raises(ValueError, match="schemas differ"):
        run_pipeline_many([a, b], root)

    assert not list((root / "gold").glob("*-v*"))
    assert not list((root / "gold").glob(".silver-stage-*"))
    assert len(list((root / "silver").glob("*-v7"))) == 2

    corrected = write_source(b.source, [flight(8, 2)])
    result = run_pipeline_many([a, corrected], root)

    assert summarize(result.gold, ())[0]["records"] == 2


def test_empty_selection_and_missing_descriptions_fail_before_ingestion(tmp_path):
    root = tmp_path / "data"

    with pytest.raises(ValueError, match="CSV"):
        run_pipeline_many([], root)

    with pytest.raises(ValueError, match="description"):
        run_pipeline_many(
            [PipelineInput(tmp_path / "a", "ok"), PipelineInput(tmp_path / "b", " ")],
            root,
        )

    assert not root.exists()


def test_month_and_reference_checks(tmp_path):
    source = write_source(tmp_path / "a.csv", [flight(7, 1)])
    batch = run_pipeline_many([source], tmp_path / "data").gold
    lookup = airport_ids(tmp_path)

    for months in ([], [MONTHS[0], MONTHS[0]], [date(2026, 7, 2)]):
        with pytest.raises(ValueError, match="month starts"):
            audit_months(batch, months, lookup)

    for expected in (MONTHS, MONTHS[1:]):
        with pytest.raises(ValueError, match="Retained months"):
            audit_months(batch, expected, lookup)

    for rows in ("", "10,A\n010,B\n", "x,A\n"):
        lookup.write_text("Code,Description\n" + rows, encoding="cp1252")

        with pytest.raises(ValueError, match="airport"):
            audit_months(batch, MONTHS[:1], lookup)


def test_result_types_match_returned_keys_and_session(tmp_path):
    source = write_source(tmp_path / "input.csv", [flight(7, 1)])
    batch = run_pipeline_many([source], tmp_path / "data").gold

    with GoldSession(batch) as session:
        rows = session.summarize(("airport_id", "month"), airport_role="destination")

        assert rows == summarize(
            batch, ("airport_id", "month"), airport_role="destination"
        )
        assert rows[0].keys() == SummaryRow.__required_keys__ | {
            "airport_role",
            "airport_id",
            "month",
        }

        ranked = rank_metrics(rows, "arrival_delay")

        assert ranked[0].keys() == RankedRow.__required_keys__ | {
            "airport_role",
            "airport_id",
            "month",
        }
        assert ranked[0]["rank"] == 1 and "rank" not in rows[0]
        assert (
            session.quality_report()["total"].keys() == QualityCounts.__required_keys__
        )


def test_code_changes_are_visible_without_splitting_the_airport_id(tmp_path):
    source = write_source(
        tmp_path / "changed.csv",
        [
            flight(7, 1),
            flight(8, 2, Origin="CCC"),
            flight(9, 3, Origin="CCC", DestAirportID="30", Dest="BBB"),
        ],
    )
    batch = run_pipeline_many([source], tmp_path / "data").gold
    report = audit_months(batch, MONTHS, airport_ids(tmp_path))

    assert [(r.airport_id, r.code) for r in report.code_variations] == [
        (10, "AAA"),
        (10, "CCC"),
        (20, "BBB"),
        (30, "BBB"),
    ]

    assert report.code_variations[0].first_observed == MONTHS[0]
    assert report.code_variations[1].last_observed == MONTHS[2]

    (row,) = summarize(batch, ("airport_id",), airport_role="origin")

    assert row["records"] == 3
    assert row["origin_codes"] == ["AAA", "CCC"]


@pytest.mark.parametrize(
    ("key", "value", "error"),
    [
        ("month", None, "Unexpected Gold month groups"),
        ("departure_denominator", 0, "populations"),
        ("arrival_delay_rate", 0.5, "rate"),
        ("departure_delayed", 2, "numerator"),
        ("candidate_repeated_in_selection", 1, "Monthly counts"),
    ],
)
def test_audit_rejects_inconsistent_month_metrics(
    tmp_path, monkeypatch, key, value, error
):
    source = write_source(tmp_path / "input.csv", [flight(7, 1)])
    batch = run_pipeline_many([source], tmp_path / "data").gold
    summarize_verified = audit._summarize_verified

    def changed_month(dimensions, connection):
        rows = summarize_verified(dimensions, connection)

        if dimensions == ("month",):
            if value is None:
                rows[0].pop(key)
            else:
                rows[0][key] = value

        return rows

    monkeypatch.setattr(audit, "_summarize_verified", changed_month)

    with pytest.raises(ValueError, match=error):
        audit_months(batch, MONTHS[:1], airport_ids(tmp_path))
