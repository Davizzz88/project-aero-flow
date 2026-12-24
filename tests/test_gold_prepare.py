import csv
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from aeroflow.gold import prepare as gold_prepare
from aeroflow.gold.prepare import Source, prepare_gold
from aeroflow.gold.quality import quality_report
from aeroflow.gold.query import rank_metrics, summarize
from aeroflow.gold.session import GoldSession
from aeroflow.infrastructure.checksum import calculate_sha256
from aeroflow.ingestion.local import ingest_local
from aeroflow.validation.profile import FLIGHT_COLUMNS
from aeroflow.validation.silver import build_silver


def sample(**changes):
    row: dict[str, str] = dict.fromkeys(FLIGHT_COLUMNS, "")
    row.update(
        {
            "FlightDate": "2026-08-01",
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
            "DepDelay": "15",
            "ArrDelay": "10",
            "extra": "original",
        }
    )
    row.update(changes)

    return row


def make_source(root, rows, header):
    root.mkdir()
    path = root / "input.csv"

    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=header)
        writer.writeheader()
        writer.writerows(rows)
    bronze = ingest_local(path, root / "bronze", "synthetic")
    silver = build_silver(bronze, root / "silver", batch_size=1)

    return Source(bronze, silver)


@pytest.mark.parametrize("folder", ["retained=false", "[ab]"])
def test_queries_read_only_the_verified_parquet(tmp_path, folder):
    source = make_source(tmp_path / "source", [sample()], (*FLIGHT_COLUMNS, "extra"))
    batch = prepare_gold([source], tmp_path / folder)

    for name in ("a", "b"):
        prepare_gold([source], tmp_path / name)

    assert summarize(batch, ())[0]["records"] == 1
    assert quality_report(batch)["total"]["retained"] == 1

    with GoldSession(batch) as session:
        assert session.summarize(())[0]["records"] == 1
        assert session.quality_report()["total"]["retained"] == 1


def test_source_counts_must_balance_even_when_totals_are_unchanged(tmp_path):
    header = (*FLIGHT_COLUMNS, "extra")
    a = make_source(tmp_path / "a", [sample()], header)
    b = make_source(tmp_path / "b", [sample(extra="different")], header)
    batch = prepare_gold([a, b], tmp_path / "gold")
    path = batch / "manifest.json"
    manifest = json.loads(path.read_text(encoding="utf-8"))
    manifest["source_counts"][a.bronze.stem]["input"] += 1
    manifest["source_counts"][b.bronze.stem]["input"] -= 1
    path.write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.raises(ValueError, match="source counts"):
        summarize(batch, ())
    with pytest.raises(ValueError, match="source counts"):
        prepare_gold([a, b], tmp_path / "gold")


def test_cross_source_dedup_compares_all_original_fields_by_name(tmp_path):
    header = (*FLIGHT_COLUMNS, "extra")
    a = make_source(tmp_path / "a", [sample(), sample(OriginAirportID="")], header)
    b = make_source(
        tmp_path / "b", [sample(), sample(extra="changed")], tuple(reversed(header))
    )
    result = prepare_gold([b, a], tmp_path / "gold")
    manifest = json.loads((result / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["counts"] == {
        "input": 4,
        "silver": 3,
        "quarantine": 1,
        "retained": 2,
        "excluded_exact_duplicates": 1,
    }
    facts = pq.read_table(result / "facts.parquet").to_pylist()
    lineage = pq.read_table(result / "lineage.parquet").to_pylist()

    assert len(facts) == 2

    removed = [entry for entry in lineage if not entry["retained"]]

    assert len(removed) == 1
    assert removed[0]["retained_source_sha256"] == min(a.bronze.stem, b.bronze.stem)
    assert len(pq.read_table(result / "quarantine.parquet")) == 1

    quality = quality_report(result)

    assert quality["total"]["input"] == 4
    assert quality["total"]["retained"] == 2
    assert quality["total"]["excluded_exact_duplicates"] == 1
    assert quality["total"]["candidate_repeated_in_selection"] == 1
    assert quality["total"]["quarantine_reasons"] == {
        "OriginAirportID:missing_or_invalid_airport_id": 1,
    }

    attribution = quality["total"]["quarantine_attribution"]

    assert attribution["origin_id"] == {"provisional": {}, "unattributable": 1}
    assert attribution["destination_id"] == {
        "provisional": {"16869": 1},
        "unattributable": 0,
    }
    assert attribution["flight_date"] == {
        "provisional": {"2026-08-01": 1},
        "unattributable": 0,
    }
    assert prepare_gold([a, b], tmp_path / "gold") == result


def test_disjoint_dates_do_not_rule_out_duplicates_inside_a_source(tmp_path):
    header = (*FLIGHT_COLUMNS, "extra")
    july = sample(FlightDate="2026-07-31")
    early = make_source(tmp_path / "early", [july, july], header)
    late = make_source(tmp_path / "late", [sample(FlightDate="2026-08-01")], header)

    batch = prepare_gold([early, late], tmp_path / "gold")
    lineage = pq.read_table(batch / "lineage.parquet").to_pylist()
    july_rows = [r for r in lineage if r["source_sha256"] == early.bronze.stem]
    assert sorted(
        (r["source_row"], r["retained"], r["retained_source_row"]) for r in july_rows
    ) == [(1, True, 1), (2, False, 1)]
    assert all(r["retained_source_sha256"] == early.bronze.stem for r in july_rows)
    assert pq.read_table(batch / "facts.parquet").num_rows == 2


def test_late_source_changes_retained_copy_only_in_new_batch(tmp_path):
    header = (*FLIGHT_COLUMNS, "extra")
    a = make_source(tmp_path / "a", [sample()], header)
    b = make_source(tmp_path / "b", [sample()], tuple(reversed(header)))
    later, initial = sorted((a, b), key=lambda source: source.bronze.stem)

    original = prepare_gold([initial], tmp_path / "gold")
    expanded = prepare_gold([initial, later], tmp_path / "gold")
    reversed_batch = prepare_gold([later, initial], tmp_path / "independent")

    assert original != expanded
    assert expanded.name == reversed_batch.name
    original_rows = pq.read_table(original / "lineage.parquet").to_pylist()
    assert len(original_rows) == 1
    assert original_rows[0]["retained_source_sha256"] == initial.bronze.stem
    for batch in (expanded, reversed_batch):
        rows = pq.read_table(batch / "lineage.parquet").to_pylist()
        assert len(rows) == 2
        assert {r["source_sha256"]: r["retained"] for r in rows} == {
            initial.bronze.stem: False,
            later.bronze.stem: True,
        }
        assert all(r["retained_source_sha256"] == later.bronze.stem for r in rows)
        facts = pq.read_table(batch / "facts.parquet", columns=["source_sha256"])
        assert facts["source_sha256"].to_pylist() == [later.bronze.stem]


def test_different_source_columns_abort_without_publishing(tmp_path):
    header = (*FLIGHT_COLUMNS, "extra")
    a = make_source(tmp_path / "a", [sample()], header)
    b = make_source(tmp_path / "b", [sample(other="x")], (*header, "other"))
    target = tmp_path / "gold"

    with pytest.raises(ValueError, match="schemas differ"):
        prepare_gold([a, b], target)

    assert not list(target.glob("*-v*"))


def test_same_bronze_content_is_selected_once_with_copy_count(tmp_path):
    source = make_source(tmp_path / "a", [sample()], (*FLIGHT_COLUMNS, "extra"))
    batch = prepare_gold([source, source], tmp_path / "gold")
    report = quality_report(batch)

    assert report["total"]["input"] == 1
    assert report["total"]["retained"] == 1
    assert report["total"]["selected_copies"] == 2
    assert report["sources"][source.bronze.stem]["selected_copies"] == 2
    assert prepare_gold([source, source], tmp_path / "gold") == batch


def test_same_bronze_with_equivalent_silver_row_groups_is_accepted(tmp_path):
    rows = [sample(Flight_Number_Reporting_Airline=str(i)) for i in range(3)]
    source = make_source(tmp_path / "a", rows, (*FLIGHT_COLUMNS, "extra"))
    other_silver = build_silver(
        source.bronze, tmp_path / "other_silver", batch_size=100
    )

    assert calculate_sha256(str(source.silver / "silver.parquet")) != calculate_sha256(
        str(other_silver / "silver.parquet")
    )

    batch = prepare_gold(
        [source, Source(source.bronze, other_silver)], tmp_path / "gold"
    )
    report = quality_report(batch)

    assert report["total"]["input"] == 3
    assert report["total"]["selected_copies"] == 2


def test_identical_bronze_with_different_silver_records_is_rejected(tmp_path):
    source = make_source(tmp_path / "a", [sample()], (*FLIGHT_COLUMNS, "extra"))
    other_silver = build_silver(source.bronze, tmp_path / "other_silver")
    path = other_silver / "silver.parquet"
    table = pq.read_table(path)
    index = table.schema.get_field_index("DepDelay")
    table = table.set_column(
        index, table.schema.field(index), pa.array([99.0], type=pa.float64())
    )
    pq.write_table(table, path)
    manifest_path = other_silver / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["artifacts_sha256"]["silver.parquet"] = calculate_sha256(str(path))
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.raises(ValueError, match="Silver records differ"):
        prepare_gold([source, Source(source.bronze, other_silver)], tmp_path / "gold")


def test_corrupt_existing_gold_is_not_reused(tmp_path):
    source = make_source(tmp_path / "a", [sample()], (*FLIGHT_COLUMNS, "extra"))
    target = tmp_path / "gold"
    result = prepare_gold([source], target)
    (result / "facts.parquet").write_bytes(b"corrupted")

    with pytest.raises(ValueError, match="checksum"):
        prepare_gold([source], target)


def test_gold_query_rejects_modified_manifest_identity(tmp_path):
    source = make_source(tmp_path / "a", [sample()], (*FLIGHT_COLUMNS, "extra"))
    batch = prepare_gold([source], tmp_path / "gold")
    manifest_path = batch / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["identity"]["sources"][0]["sha256"] = "0" * 64
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.raises(ValueError, match="identity mismatch"):
        summarize(batch, ())


def test_gold_v2_remains_readable_when_silver_writer_version_changes(
    tmp_path, monkeypatch
):
    source = make_source(tmp_path / "a", [sample()], (*FLIGHT_COLUMNS, "extra"))
    batch = prepare_gold([source], tmp_path / "gold")
    expected_summary = summarize(batch, ("airline",))
    expected_quality = quality_report(batch)

    monkeypatch.setattr(gold_prepare, "CONTRACT_VERSION", "8")
    monkeypatch.setattr(gold_prepare, "SILVER_SCHEMA", pa.schema([]))
    monkeypatch.setattr(gold_prepare, "QUARANTINE_SCHEMA", pa.schema([]))

    assert summarize(batch, ("airline",)) == expected_summary
    assert quality_report(batch) == expected_quality

    with GoldSession(batch) as session:
        assert session.summarize(("airline",)) == expected_summary
        assert session.quality_report() == expected_quality

    with pytest.raises(ValueError, match="requires Silver v7"):
        prepare_gold([source], tmp_path / "new_gold")


def test_gold_reader_rejects_unsupported_gold_version(tmp_path):
    source = make_source(tmp_path / "a", [sample()], (*FLIGHT_COLUMNS, "extra"))
    batch = prepare_gold([source], tmp_path / "gold")
    manifest_path = batch / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["gold_version"] = "1"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.raises(ValueError, match="Unsupported Gold contract"):
        summarize(batch, ())


def test_previous_gold_is_rejected_when_active_gold_changes(tmp_path, monkeypatch):
    source = make_source(tmp_path / "a", [sample()], (*FLIGHT_COLUMNS, "extra"))
    batch = prepare_gold([source], tmp_path / "gold")
    monkeypatch.setattr(gold_prepare, "GOLD_VERSION", "3")

    with pytest.raises(ValueError, match="Unsupported Gold contract v2"):
        summarize(batch, ())


def test_unimplemented_gold_version_cannot_publish(tmp_path, monkeypatch):
    source = make_source(tmp_path / "a", [sample()], (*FLIGHT_COLUMNS, "extra"))
    target = tmp_path / "gold"
    monkeypatch.setattr(gold_prepare, "GOLD_VERSION", "3")

    with pytest.raises(ValueError, match="No implementation for Gold contract v3"):
        prepare_gold([source], target)

    assert not target.exists()


def test_unimplemented_gold_version_cannot_be_read(tmp_path, monkeypatch):
    source = make_source(tmp_path / "a", [sample()], (*FLIGHT_COLUMNS, "extra"))
    batch = prepare_gold([source], tmp_path / "gold")
    manifest_path = batch / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["gold_version"] = "3"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    monkeypatch.setattr(gold_prepare, "GOLD_VERSION", "3")

    with pytest.raises(ValueError, match="No implementation for Gold contract v3"):
        summarize(batch, ())


def test_silver_version_change_alone_does_not_authorize_gold_input(
    tmp_path, monkeypatch
):
    source = make_source(tmp_path / "a", [sample()], (*FLIGHT_COLUMNS, "extra"))
    target = tmp_path / "gold"
    monkeypatch.setattr(gold_prepare, "CONTRACT_VERSION", "8")

    with pytest.raises(ValueError, match="requires Silver v7"):
        prepare_gold([source], target)

    assert not target.exists()


def test_gold_v2_reader_rejects_a_different_silver_contract(tmp_path):
    source = make_source(tmp_path / "a", [sample()], (*FLIGHT_COLUMNS, "extra"))
    batch = prepare_gold([source], tmp_path / "gold")
    manifest_path = batch / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["identity"]["silver_version"] = "8"
    manifest["batch_id"] = hashlib.sha256(
        json.dumps(manifest["identity"], sort_keys=True).encode()
    ).hexdigest()
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.raises(ValueError, match="requires Silver v7"):
        summarize(batch, ())


def test_gold_v2_writer_rejects_silent_silver_schema_change(tmp_path, monkeypatch):
    source = make_source(tmp_path / "a", [sample()], (*FLIGHT_COLUMNS, "extra"))
    monkeypatch.setattr(gold_prepare, "SILVER_SCHEMA", pa.schema([]))
    target = tmp_path / "gold"

    with pytest.raises(ValueError, match="requires Silver v7"):
        prepare_gold([source], target)

    assert not target.exists()


def test_gold_rejects_unreconciled_per_source_manifest_counts(tmp_path):
    source = make_source(tmp_path / "a", [sample()], (*FLIGHT_COLUMNS, "extra"))
    batch = prepare_gold([source], tmp_path / "gold")
    manifest_path = batch / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["source_counts"][source.bronze.stem]["input"] += 1
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.raises(ValueError, match="source counts do not reconcile"):
        quality_report(batch)


def test_gold_session_reuses_one_verification_and_matches_standalone(
    tmp_path, monkeypatch
):
    source = make_source(tmp_path / "a", [sample()], (*FLIGHT_COLUMNS, "extra"))
    batch = prepare_gold([source], tmp_path / "gold")
    expected_summary = summarize(batch, ("airline",))
    expected_quality = quality_report(batch)
    hashes = []
    real_hash = gold_prepare.calculate_sha256

    def count_hash(path):
        hashes.append(path)
        return real_hash(path)

    monkeypatch.setattr(gold_prepare, "calculate_sha256", count_hash)

    with GoldSession(batch) as session:
        assert len(hashes) == 3
        assert session.summarize(("airline",)) == expected_summary
        assert (
            session.summarize(("airline",), filters={"airline": "XX"})
            == expected_summary
        )
        assert session.quality_report() == expected_quality
        assert len(hashes) == 3

    with pytest.raises(RuntimeError, match="closed"):
        session.summarize(())
    session.close()

    assert summarize(batch, ("airline",)) == expected_summary
    assert len(hashes) == 6


def test_gold_session_requires_reopening_to_detect_changed_artifacts(tmp_path):
    source = make_source(tmp_path / "a", [sample()], (*FLIGHT_COLUMNS, "extra"))
    batch = prepare_gold([source], tmp_path / "gold")

    with GoldSession(batch) as session:
        facts = batch / "facts.parquet"
        before = facts.stat()
        contents = bytearray(facts.read_bytes())
        contents[len(contents) // 2] ^= 1
        facts.write_bytes(contents)
        os.utime(facts, ns=(before.st_atime_ns, before.st_mtime_ns))

        assert facts.stat().st_size == before.st_size
        assert facts.stat().st_mtime_ns == before.st_mtime_ns
        assert session.summarize(())[0]["records"] == 1

        with pytest.raises(ValueError, match="checksum"):
            summarize(batch, ())

    with pytest.raises(ValueError, match="checksum"):
        GoldSession(batch)


def test_quality_keeps_quarantined_duplicates_and_multiple_reasons_separate(tmp_path):
    bad = sample(OriginAirportID="", Cancelled="")
    source = make_source(
        tmp_path / "a", [sample(), bad, bad], (*FLIGHT_COLUMNS, "extra")
    )
    batch = prepare_gold([source], tmp_path / "gold")
    total = quality_report(batch)["total"]

    assert total["silver"] == 1
    assert total["quarantine"] == 2
    assert total["excluded_exact_duplicates"] == 0
    assert total["quarantine_exact_duplicates_in_source"] == 1
    assert total["quarantine_reasons"] == {
        "OriginAirportID:missing_or_invalid_airport_id": 2,
        "Cancelled:missing_or_invalid_flag": 2,
    }


def test_quarantine_attribution_matches_silver_date_and_airport_rules(tmp_path):
    source = make_source(
        tmp_path / "a",
        [
            sample(Cancelled="", FlightDate="20260801", OriginAirportID="00010135"),
            sample(Cancelled="", FlightDate="2026-02-30", OriginAirportID="+1"),
        ],
        (*FLIGHT_COLUMNS, "extra"),
    )
    batch = prepare_gold([source], tmp_path / "gold")
    report = quality_report(batch)["total"]

    assert report["quarantine"] == 2
    assert report["quarantine_attribution"]["flight_date"] == {
        "provisional": {"2026-08-01": 1},
        "unattributable": 1,
    }
    assert report["quarantine_attribution"]["origin_id"] == {
        "provisional": {"10135": 1},
        "unattributable": 1,
    }
    assert report["quarantine_reasons"]["FlightDate:missing_or_invalid_date"] == 1
    assert (
        report["quarantine_reasons"]["OriginAirportID:missing_or_invalid_airport_id"]
        == 1
    )


def test_metrics_reconcile_status_missing_duplicates_and_quantiles(tmp_path):
    rows = [
        sample(
            Flight_Number_Reporting_Airline="1",
            Cancelled="1",
            DepDelay="40",
            ArrDelay="",
        ),
        sample(
            Flight_Number_Reporting_Airline="2",
            Diverted="1",
            DepDelay="20",
            ArrDelay="",
        ),
        sample(Flight_Number_Reporting_Airline="3", DepDelay="15", ArrDelay="14"),
        sample(Flight_Number_Reporting_Airline="4", DepDelay="0", ArrDelay="15"),
        sample(Flight_Number_Reporting_Airline="5", DepDelay="", ArrDelay=""),
    ]
    source = make_source(tmp_path / "a", [*rows, rows[2]], (*FLIGHT_COLUMNS, "extra"))
    batch = prepare_gold([source], tmp_path / "gold")
    result = summarize(batch, ("date", "airport_id"), airport_role="origin")[0]

    assert result.get("airport_id") == 10135
    assert result.get("airport_role") == "origin"
    assert (
        result["accepted_before_exact_dedup"],
        result["exact_duplicates_excluded"],
        result["records"],
    ) == (6, 1, 5)
    assert (
        result["excluded_departure_denominator"],
        result["excluded_departure_delayed"],
    ) == (1, 1)
    assert (
        result["excluded_arrival_denominator"],
        result["excluded_arrival_delayed"],
    ) == (1, 0)
    assert (result["cancelled"], result["diverted"]) == (1, 1)
    assert (
        result["departure_status_excluded"],
        result["departure_missing"],
        result["departure_denominator"],
        result["departure_delayed"],
    ) == (1, 1, 3, 2)
    assert (
        result["arrival_status_excluded"],
        result["arrival_missing"],
        result["arrival_denominator"],
        result["arrival_delayed"],
    ) == (2, 1, 2, 1)
    assert result["departure_all_quantiles"] == pytest.approx([15, 19, 19.5, 19.9])
    assert result["departure_delayed_quantiles"] == pytest.approx(
        [17.5, 19.5, 19.75, 19.95]
    )
    assert result["arrival_all_quantiles"] == pytest.approx([14.5, 14.9, 14.95, 14.99])
    assert result["arrival_delayed_quantiles"] == pytest.approx([15, 15, 15, 15])
    assert result["arrival_delay_rate"] == 0.5
    assert summarize(batch, ("departure_hour",))[0].get("departure_hour") == "09:00"
    assert summarize(batch, ("airline",), filters={"airline": "not-present"}) == []


def test_zero_denominators_remain_null_and_empty_groups_are_not_invented(tmp_path):
    source = make_source(
        tmp_path / "a",
        [sample(Cancelled="1", DepDelay="40", ArrDelay="")],
        (*FLIGHT_COLUMNS, "extra"),
    )
    batch = prepare_gold([source], tmp_path / "gold")
    record = summarize(batch, ("airline",))[0]

    assert record["records"] == 1
    assert record["departure_denominator"] == record["arrival_denominator"] == 0
    assert record["departure_delay_rate"] is None
    assert record["arrival_delay_rate"] is None
    assert record["departure_all_quantiles"] is None
    assert rank_metrics([record], "departure_delay")[0]["rank"] is None
    assert rank_metrics([record], "departure_delay", minimum_denominator=1) == []


def test_empty_source_produces_valid_gold_with_no_artificial_groups(tmp_path):
    source = make_source(tmp_path / "a", [], (*FLIGHT_COLUMNS, "extra"))
    batch = prepare_gold([source], tmp_path / "gold")
    total = summarize(batch, ())[0]

    assert total["records"] == 0
    assert total["departure_delay_rate"] is None
    assert total["departure_all_quantiles"] is None
    assert summarize(batch, ("airline",)) == []
    assert quality_report(batch)["total"]["input"] == 0


def test_quantiles_are_recomputed_from_values_across_dates(tmp_path):
    rows = [
        sample(
            Flight_Number_Reporting_Airline=str(i),
            FlightDate="2026-08-01" if i < 2 else "2026-08-02",
            DepDelay=str(value),
            ArrDelay=str(value),
        )
        for i, value in enumerate((0, 10, 20, 30))
    ]
    source = make_source(tmp_path / "a", rows, (*FLIGHT_COLUMNS, "extra"))
    batch = prepare_gold([source], tmp_path / "gold")
    monthly = summarize(batch, ("month",))[0]

    assert monthly["departure_all_quantiles"] == pytest.approx([15, 27, 28.5, 29.7])
    assert monthly["arrival_all_quantiles"] == pytest.approx([15, 27, 28.5, 29.7])
    assert monthly["departure_delayed_quantiles"] == pytest.approx([25, 29, 29.5, 29.9])


def test_ranking_uses_exact_fractions_competition_and_metric_denominator():
    rows = [
        {"id": "a", "departure_delayed": 1, "departure_denominator": 3},
        {"id": "b", "departure_delayed": 2, "departure_denominator": 6},
        {"id": "c", "departure_delayed": 1, "departure_denominator": 4},
        {"id": "empty", "departure_delayed": 0, "departure_denominator": 0},
    ]
    ranked = rank_metrics(rows, "departure_delay")

    assert [(r["id"], r["rank"]) for r in ranked] == [
        ("a", 1),
        ("b", 1),
        ("c", 3),
        ("empty", None),
    ]
    assert [
        r["id"] for r in rank_metrics(rows, "departure_delay", minimum_denominator=4)
    ] == ["b", "c"]


def test_route_airline_calendar_and_midnight_groups_reaggregate_records(tmp_path):
    rows = [
        sample(
            Flight_Number_Reporting_Airline="1",
            FlightDate="2026-08-01",
            DepDelay="15",
            CRSDepTime="2400",
        ),
        sample(
            Flight_Number_Reporting_Airline="2",
            FlightDate="2026-08-02",
            DepDelay="0",
            Reporting_Airline="YY",
        ),
        sample(
            Flight_Number_Reporting_Airline="3",
            FlightDate="2026-08-02",
            DepDelay="20",
            OriginAirportID="16869",
            DestAirportID="10135",
            Origin="BBB",
            Dest="AAA",
        ),
    ]
    source = make_source(tmp_path / "a", rows, (*FLIGHT_COLUMNS, "extra"))
    batch = prepare_gold([source], tmp_path / "gold")

    routes = summarize(batch, ("month", "origin_id", "destination_id"))

    assert [
        (r.get("origin_id"), r.get("destination_id"), r["records"]) for r in routes
    ] == [
        (10135, 16869, 2),
        (16869, 10135, 1),
    ]
    assert routes[0]["departure_delay_rate"] == 0.5
    assert summarize(batch, ("airline",), filters={"airline": "YY"})[0]["records"] == 1

    hours = summarize(batch, ("departure_hour",))

    assert [(r.get("departure_hour"), r["records"]) for r in hours] == [
        ("09:00", 2),
        ("24:00", 1),
    ]

    weekdays = summarize(batch, ("weekday",))

    assert [(r.get("weekday"), r["records"]) for r in weekdays] == [(6, 1), (7, 2)]
    assert summarize(batch, ("year",))[0].get("year") == 2026
    assert summarize(batch, (), start_date=date(2026, 8, 2))[0]["records"] == 2

    with pytest.raises(ValueError, match="Start date"):
        summarize(batch, (), start_date=date(2026, 8, 2), end_date=date(2026, 8, 1))

    with pytest.raises(ValueError, match="Unknown filter"):
        summarize(batch, (), filters={"unknown) OR 1=1 --": "x"})

    destination = summarize(batch, ("airport_id",), airport_role="destination")

    assert [(r.get("airport_id"), r["records"]) for r in destination] == [
        (10135, 1),
        (16869, 2),
    ]


@pytest.mark.parametrize("after_publication", [False, True])
def test_interrupted_gold_preparation_recovers_without_partial_publication(
    tmp_path, after_publication
):
    source = make_source(tmp_path / "a", [sample()], (*FLIGHT_COLUMNS, "extra"))
    target = tmp_path / "gold"
    script = """
import os, sys
from pathlib import Path
from aeroflow.gold import prepare
real_rename = os.rename
def crash(*args):
    if sys.argv[4] == 'after': real_rename(*args)
    os._exit(9)
os.rename = crash
prepare.prepare_gold([prepare.Source(Path(sys.argv[1]), Path(sys.argv[2]))], Path(sys.argv[3]))
"""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            script,
            str(source.bronze),
            str(source.silver),
            str(target),
            "after" if after_publication else "before",
        ],
        check=False,
    )

    assert result.returncode == 9
    assert len(list(target.glob("*-v*"))) == int(after_publication)

    unknown = target / ".silver-stage-unknown"
    unknown.mkdir()
    (unknown / "keep.txt").write_text("keep", encoding="utf-8")

    assert prepare_gold([source], target).is_dir()
    assert (unknown / "keep.txt").read_text(encoding="utf-8") == "keep"

    with sqlite3.connect(target / "ingestion_runs.sqlite3") as db:
        statuses = db.execute("SELECT status FROM runs ORDER BY rowid").fetchall()

    assert statuses == [("interrupted",), ("succeeded",)]


def test_gold_rejects_a_different_valid_silver_layout_during_processing(
    tmp_path, monkeypatch
):
    source = make_source(
        tmp_path / "a", [sample(), sample()], (*FLIGHT_COLUMNS, "extra")
    )
    replacement = build_silver(source.bronze, tmp_path / "replacement", batch_size=100)
    original_verify = gold_prepare.verify_silver

    def verify_then_replace(path, digest):
        manifest = original_verify(path, digest)

        for name in ("silver.parquet", "manifest.json"):
            (path / name).write_bytes((replacement / name).read_bytes())

        return manifest

    monkeypatch.setattr(gold_prepare, "verify_silver", verify_then_replace)
    target = tmp_path / "gold"

    with pytest.raises(ValueError, match="Silver artifacts changed"):
        prepare_gold([source], target)

    assert not list(target.glob("*-v*"))


def test_quarantine_before_a_retained_candidate_does_not_remove_the_fact(tmp_path):
    source = make_source(
        tmp_path / "a",
        [sample(Cancelled=""), sample(), sample()],
        (*FLIGHT_COLUMNS, "extra"),
    )
    batch = prepare_gold([source], tmp_path / "gold")
    summary = summarize(batch, ())[0]

    assert summary["records"] == 1
    assert summary["exact_duplicates_excluded"] == 1
    assert summary["candidate_repeated_in_source"] == 1
    assert summary["candidate_repeated_in_selection"] == 0

    lineage = pq.read_table(batch / "lineage.parquet").to_pylist()

    assert [r["retained_source_row"] for r in lineage] == [2, 2]
