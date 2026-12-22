import csv
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date
from math import isclose
from pathlib import Path

import duckdb

from aeroflow.gold.lineage import connect_lineage
from aeroflow.gold.prepare import verify_gold
from aeroflow.gold.quality import _quality_report_verified
from aeroflow.gold.query import _summarize_verified
from aeroflow.gold.results import QualityReport, SummaryRow
from aeroflow.infrastructure.checksum import calculate_sha256
from aeroflow.validation.silver_v7_field_rules import parse_airport_id


@dataclass(frozen=True)
class MonthChecks:
    month: date
    days_observed: int
    unknown_origin_ids: tuple[int, ...]
    unknown_destination_ids: tuple[int, ...]
    cancelled_without_code: int
    code_without_cancellation: int
    diversion_outcome_without_diversion: int
    cancelled_with_departure_delay: int


@dataclass(frozen=True)
class AirportCodeObservation:
    airport_id: int
    code: str
    first_observed: date
    last_observed: date


@dataclass(frozen=True)
class MonthlyAudit:
    batch_id: str
    airport_lookup_sha256: str
    checks: tuple[MonthChecks, ...]
    code_variations: tuple[AirportCodeObservation, ...]
    months: list[SummaryRow]
    overall: SummaryRow
    quality: QualityReport


def _airport_ids(path: Path) -> set[int]:
    """BTS airport lookup exports are Code,Description with Windows-1252 text."""
    ids: set[int] = set()

    with path.open(encoding="cp1252", newline="") as file:
        rows = csv.reader(file, strict=True)

        if next(rows, None) != ["Code", "Description"]:
            raise ValueError("Expected BTS airport lookup columns Code,Description")

        for row in rows:
            airport_id = parse_airport_id(row[0]) if len(row) == 2 else None

            if airport_id is None or airport_id in ids:
                raise ValueError(
                    f"Invalid or duplicate airport ID at line {rows.line_num}"
                )

            ids.add(airport_id)

    if not ids:
        raise ValueError("Empty airport lookup")

    return ids


def _check_metrics(row: SummaryRow) -> None:
    records = row["records"]

    if row["accepted_before_exact_dedup"] != records + row["exact_duplicates_excluded"]:
        raise ValueError("Gold duplicate counts do not reconcile")

    if (
        row["departure_status_excluded"] != row["cancelled"]
        or row["arrival_status_excluded"] != row["cancelled"] + row["diverted"]
        or row["departure_denominator"]
        + row["departure_missing"]
        + row["departure_status_excluded"]
        != records
        or row["arrival_denominator"]
        + row["arrival_missing"]
        + row["arrival_status_excluded"]
        != records
    ):
        raise ValueError("Gold delay populations do not reconcile")

    for numerator, denominator, rate in (
        (row["cancelled"], records, row["cancellation_rate"]),
        (row["diverted"], records, row["diversion_rate"]),
        (
            row["departure_delayed"],
            row["departure_denominator"],
            row["departure_delay_rate"],
        ),
        (row["arrival_delayed"], row["arrival_denominator"], row["arrival_delay_rate"]),
    ):
        if not 0 <= numerator <= denominator:
            raise ValueError("Invalid Gold numerator or denominator")

        if denominator == 0:
            if rate is not None:
                raise ValueError("Expected a null rate for an empty population")

        elif rate is None or not isclose(rate, numerator / denominator, rel_tol=1e-12):
            raise ValueError("Gold rate does not match its population")


def _monthly_checks(
    connection: duckdb.DuckDBPyConnection, airports: set[int]
) -> tuple[MonthChecks, ...]:
    rows = connection.execute("""
        SELECT CAST(date_trunc('month', FlightDate) AS DATE) AS month_start,
               count(DISTINCT FlightDate),
               list(DISTINCT OriginAirportID), list(DISTINCT DestAirportID),
               count(*) FILTER (WHERE Cancelled = 1 AND CancellationCode IS NULL),
               count(*) FILTER (WHERE Cancelled = 0 AND CancellationCode IS NOT NULL),
               count(*) FILTER (WHERE Diverted = 0 AND DivReachedDest IS NOT NULL),
               count(*) FILTER (WHERE Cancelled = 1 AND DepDelay IS NOT NULL)
        FROM lineage WHERE retained
        GROUP BY month_start ORDER BY month_start
    """).fetchall()

    return tuple(
        MonthChecks(
            month,
            days,
            tuple(sorted(set(origins) - airports)),
            tuple(sorted(set(destinations) - airports)),
            missing,
            extra,
            outcome,
            delay,
        )
        for month, days, origins, destinations, missing, extra, outcome, delay in rows
    )


def _code_variations(
    connection: duckdb.DuckDBPyConnection,
) -> tuple[AirportCodeObservation, ...]:
    """Report many-to-one mappings in either direction across both airport roles."""
    rows = connection.execute("""
        WITH endpoints AS (
            SELECT OriginAirportID AS airport_id, Origin AS code, FlightDate
            FROM lineage WHERE retained
            UNION ALL
            SELECT DestAirportID, Dest, FlightDate FROM lineage WHERE retained
        )
        SELECT airport_id, code, min(FlightDate), max(FlightDate)
        FROM endpoints
        GROUP BY airport_id, code
        QUALIFY count(*) OVER (PARTITION BY airport_id) > 1
             OR count(*) OVER (PARTITION BY code) > 1
        ORDER BY airport_id, min(FlightDate), code
    """).fetchall()

    return tuple(AirportCodeObservation(*row) for row in rows)


def audit_months(
    batch: Path, expected_months: Sequence[date], airport_lookup: Path
) -> MonthlyAudit:
    """Require exactly the named months among retained rows. Findings do not drop rows."""
    expected = set(expected_months)

    if (
        not expected
        or len(expected) != len(expected_months)
        or any(type(month) is not date or month.day != 1 for month in expected)
    ):
        raise ValueError("Specify distinct month starts as dates")

    lookup_digest = calculate_sha256(airport_lookup)
    airports = _airport_ids(airport_lookup)

    if calculate_sha256(airport_lookup) != lookup_digest:
        raise ValueError("Airport lookup changed during reading")

    manifest = verify_gold(batch)

    with connect_lineage(batch) as connection:
        checks = _monthly_checks(connection, airports)

        if {check.month for check in checks} != expected:
            raise ValueError("Retained months differ from expected months")

        variations = _code_variations(connection)
        months = _summarize_verified(("month",), connection)
        overall = _summarize_verified((), connection)[0]
        quality = _quality_report_verified(batch, manifest, connection)

    if [row.get("month") for row in months] != sorted(expected):
        raise ValueError("Unexpected Gold month groups")

    for row in [*months, overall]:
        _check_metrics(row)

    summed: Counter[str] = Counter()

    for row in months:
        summed.update({key: value for key, value in row.items() if type(value) is int})

    if dict(summed) != {
        key: value for key, value in overall.items() if type(value) is int
    }:
        raise ValueError("Monthly counts do not reconcile")

    total = quality["total"]

    if (
        total["retained"] != overall["records"]
        or total["silver"] != overall["accepted_before_exact_dedup"]
        or total["excluded_exact_duplicates"] != overall["exact_duplicates_excluded"]
        or total["candidate_repeated_in_source"]
        != overall["candidate_repeated_in_source"]
        or total["candidate_repeated_in_selection"]
        != overall["candidate_repeated_in_selection"]
    ):
        raise ValueError("Gold summary and quality report disagree")

    return MonthlyAudit(
        manifest["batch_id"],
        lookup_digest,
        checks,
        variations,
        months,
        overall,
        quality,
    )
