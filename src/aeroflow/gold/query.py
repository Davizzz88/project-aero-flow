import json
from collections.abc import Mapping, Sequence
from datetime import date
from fractions import Fraction
from pathlib import Path
from typing import Any, cast, overload

import duckdb

from aeroflow.gold.lineage import connect_lineage
from aeroflow.gold.prepare import verify_gold
from aeroflow.gold.results import AirportRole, RankedRow, SummaryRow

__all__ = ["DIMENSIONS", "AirportRole", "rank_metrics", "summarize"]

DIMENSIONS = {
    "date": '"FlightDate"',
    "weekday": 'isodow("FlightDate")',
    "month": "CAST(date_trunc('month', \"FlightDate\") AS DATE)",
    "year": 'CAST(year("FlightDate") AS INTEGER)',
    "airline": '"Reporting_Airline"',
    "origin_id": '"OriginAirportID"',
    "destination_id": '"DestAirportID"',
    "departure_hour": (
        "CASE WHEN \"CRSDepTime_minutes\" = 1440 THEN '24:00' "
        "ELSE lpad(CAST(CAST(floor(\"CRSDepTime_minutes\" / 60) AS INTEGER) AS VARCHAR), 2, '0') "
        "|| ':00' END"
    ),
}


def summarize(
    batch: Path,
    dimensions: tuple[str, ...],
    *,
    airport_role: AirportRole | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    filters: dict[str, Any] | None = None,
) -> list[SummaryRow]:
    """Return counts, rates and exact quantiles for requested dimensions.

    An airport grouping requires a role: destination always means the scheduled
    destination. Source provenance and duplicate exclusions are in the batch.
    """
    verify_gold(batch)

    with connect_lineage(batch) as connection:
        return _summarize_verified(
            dimensions,
            connection,
            airport_role=airport_role,
            start_date=start_date,
            end_date=end_date,
            filters=filters,
        )


def _summarize_verified(
    dimensions: tuple[str, ...],
    connection: duckdb.DuckDBPyConnection,
    *,
    airport_role: AirportRole | None = None,
    start_date: date | None = None,
    end_date: date | None = None,
    filters: dict[str, Any] | None = None,
) -> list[SummaryRow]:
    expressions = dict(DIMENSIONS)

    if airport_role not in (None, "origin", "destination"):
        raise ValueError("Unknown airport role")

    if airport_role is not None:
        expressions["airport_id"] = (
            '"OriginAirportID"' if airport_role == "origin" else '"DestAirportID"'
        )

    filters = filters or {}

    if len(set(dimensions)) != len(dimensions) or any(
        d not in expressions for d in dimensions
    ):
        raise ValueError("Unknown or repeated grouping dimension")

    if any(name not in expressions for name in filters):
        raise ValueError("Unknown filter dimension")

    if start_date is not None and end_date is not None and start_date > end_date:
        raise ValueError("Start date is after end date")

    selected = [f'{expressions[d]} AS "{d}"' for d in dimensions]
    groups = ", ".join(f'"{d}"' for d in dimensions)
    conditions = []
    params: list[Any] = []

    if start_date is not None:
        conditions.append('"FlightDate" >= ?')
        params.append(start_date)

    if end_date is not None:
        conditions.append('"FlightDate" <= ?')
        params.append(end_date)

    for name, value in filters.items():
        conditions.append(f"{expressions[name]} = ?")
        params.append(value)

    where = " WHERE " + " AND ".join(conditions) if conditions else ""
    select_dims = ", ".join(selected) + ", " if selected else ""
    group_clause = " GROUP BY " + groups if groups else ""
    order_clause = " ORDER BY " + groups if groups else ""

    sql = f"""
        WITH grouped AS (
          SELECT {select_dims}
            list_sort(list(DISTINCT "Origin") FILTER (WHERE retained)) AS origin_codes,
            list_sort(list(DISTINCT "Dest") FILTER (WHERE retained)) AS destination_codes,
            count(*) AS accepted_before_exact_dedup,
            count(*) FILTER (WHERE NOT retained) AS exact_duplicates_excluded,
            count(*) FILTER (WHERE retained) AS records,
            count(*) FILTER (WHERE retained AND is_candidate_key_repeated) AS candidate_repeated_in_source,
            count(*) FILTER (WHERE retained AND candidate_position > 1) AS candidate_repeated_in_selection,
            count(*) FILTER (WHERE retained AND "Cancelled" = 1) AS cancelled,
            count(*) FILTER (WHERE retained AND "Diverted" = 1) AS diverted,
            count(*) FILTER (WHERE NOT retained AND "Cancelled" = 1) AS excluded_cancelled,
            count(*) FILTER (WHERE NOT retained AND "Diverted" = 1) AS excluded_diverted,
            count(*) FILTER (WHERE NOT retained AND "Cancelled" = 0 AND "DepDelay" IS NOT NULL) AS excluded_departure_denominator,
            count(*) FILTER (WHERE NOT retained AND "Cancelled" = 0 AND "DepDelay" >= 15) AS excluded_departure_delayed,
            count(*) FILTER (WHERE NOT retained AND "Cancelled" = 0 AND "Diverted" = 0 AND "ArrDelay" IS NOT NULL) AS excluded_arrival_denominator,
            count(*) FILTER (WHERE NOT retained AND "Cancelled" = 0 AND "Diverted" = 0 AND "ArrDelay" >= 15) AS excluded_arrival_delayed,
            count(*) FILTER (WHERE retained AND "Cancelled" = 1) AS departure_status_excluded,
            count(*) FILTER (WHERE retained AND "Cancelled" = 0 AND "DepDelay" IS NULL) AS departure_missing,
            count(*) FILTER (WHERE retained AND "Cancelled" = 0 AND "DepDelay" IS NOT NULL) AS departure_denominator,
            count(*) FILTER (WHERE retained AND "Cancelled" = 0 AND "DepDelay" >= 15) AS departure_delayed,
            count(*) FILTER (WHERE retained AND ("Cancelled" = 1 OR "Diverted" = 1)) AS arrival_status_excluded,
            count(*) FILTER (WHERE retained AND "Cancelled" = 0 AND "Diverted" = 0 AND "ArrDelay" IS NULL) AS arrival_missing,
            count(*) FILTER (WHERE retained AND "Cancelled" = 0 AND "Diverted" = 0 AND "ArrDelay" IS NOT NULL) AS arrival_denominator,
            count(*) FILTER (WHERE retained AND "Cancelled" = 0 AND "Diverted" = 0 AND "ArrDelay" >= 15) AS arrival_delayed,
            quantile_cont("DepDelay", [0.5, 0.9, 0.95, 0.99]) FILTER (WHERE retained AND "Cancelled" = 0) AS departure_all_quantiles,
            quantile_cont("DepDelay", [0.5, 0.9, 0.95, 0.99]) FILTER (WHERE retained AND "Cancelled" = 0 AND "DepDelay" >= 15) AS departure_delayed_quantiles,
            quantile_cont("ArrDelay", [0.5, 0.9, 0.95, 0.99]) FILTER (WHERE retained AND "Cancelled" = 0 AND "Diverted" = 0) AS arrival_all_quantiles,
            quantile_cont("ArrDelay", [0.5, 0.9, 0.95, 0.99]) FILTER (WHERE retained AND "Cancelled" = 0 AND "Diverted" = 0 AND "ArrDelay" >= 15) AS arrival_delayed_quantiles
          FROM numbered_lineage{where}{group_clause}
        )
        SELECT *, cancelled::DOUBLE / nullif(records, 0) AS cancellation_rate,
          diverted::DOUBLE / nullif(records, 0) AS diversion_rate,
          departure_delayed::DOUBLE / nullif(departure_denominator, 0) AS departure_delay_rate,
          arrival_delayed::DOUBLE / nullif(arrival_denominator, 0) AS arrival_delay_rate
        FROM grouped{order_clause}
    """

    cursor = connection.execute(sql, params)
    names = [item[0] for item in cursor.description]
    expected = SummaryRow.__required_keys__.union(dimensions)

    if set(names) != expected or len(names) != len(expected):
        raise ValueError("Unexpected Gold summary columns")
    result = [
        cast(SummaryRow, dict(zip(names, values, strict=True)))
        for values in cursor.fetchall()
    ]

    if airport_role is not None:
        for record in result:
            record["airport_role"] = airport_role

    return result


@overload
def rank_metrics(
    records: Sequence[SummaryRow], metric: str, *, minimum_denominator: int = 0
) -> list[RankedRow]: ...


@overload
def rank_metrics(
    records: list[dict[str, Any]], metric: str, *, minimum_denominator: int = 0
) -> list[dict[str, Any]]: ...


def rank_metrics(
    records: Sequence[Mapping[str, Any]], metric: str, *, minimum_denominator: int = 0
) -> list[RankedRow] | list[dict[str, Any]]:
    """Rank a rate exactly, using competition ranks and retaining undefined rates."""
    metrics = {
        "cancellation": ("cancelled", "records"),
        "diversion": ("diverted", "records"),
        "departure_delay": ("departure_delayed", "departure_denominator"),
        "arrival_delay": ("arrival_delayed", "arrival_denominator"),
    }

    if (
        metric not in metrics
        or type(minimum_denominator) is not int
        or minimum_denominator < 0
    ):
        raise ValueError("Invalid ranking metric or minimum denominator")

    numerator, denominator = metrics[metric]
    included = []

    for record in records:
        n, d = record[numerator], record[denominator]

        if type(n) is not int or type(d) is not int or not 0 <= n <= d:
            raise ValueError("Invalid ranking counts")

        if d >= minimum_denominator:
            included.append((Fraction(n, d) if d else None, dict(record)))

    included.sort(
        key=lambda item: (
            item[0] is None,
            -item[0] if item[0] is not None else Fraction(0),
            json.dumps(item[1], sort_keys=True, default=str),
        )
    )

    previous: Fraction | None = None
    previous_rank = 0

    for position, (rate, record) in enumerate(included, start=1):
        if rate is None:
            record["rank"] = None
        else:
            if rate != previous:
                previous_rank = position
            record["rank"] = previous_rank
            previous = rate

    return [record for _, record in included]
