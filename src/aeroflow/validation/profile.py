import csv
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from aeroflow.validation.status import GROUPS, classify_status_flags

FLIGHT_COLUMNS = (
    "FlightDate",
    "Reporting_Airline",
    "Flight_Number_Reporting_Airline",
    "Tail_Number",
    "Origin",
    "Dest",
    "OriginAirportID",
    "DestAirportID",
    "CRSDepTime",
    "DepTime",
    "DepDelay",
    "CRSArrTime",
    "ArrTime",
    "ArrDelay",
    "Cancelled",
    "CancellationCode",
    "Diverted",
    "DivReachedDest",
    "LateAircraftDelay",
)


@dataclass
class FlightProfile:
    total_rows: int
    status_counts: dict[str, int]
    missing_by_status: dict[str, dict[str, int]]


def profile_flights(path: Path, chunk_size: int = 50_000) -> FlightProfile:
    """Count status flags and blank fields; blanks are not automatically invalid.

    Blank means empty or whitespace-only. Other tokens are retained as values;
    the profile does not establish whether a nonblank value is valid.
    """
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")

    with path.open(encoding="utf-8-sig", newline="") as file:
        header = next(csv.reader(file), None)

    if header is None:
        raise ValueError("CSV is empty and has no header")

    if len(header) != len(set(header)):
        raise ValueError("CSV contains duplicate column names")

    missing_columns = sorted(set(FLIGHT_COLUMNS) - set(header))

    if missing_columns:
        raise ValueError(
            f"CSV is missing required profile columns: {', '.join(missing_columns)}"
        )

    result = FlightProfile(
        total_rows=0,
        status_counts=dict.fromkeys(GROUPS, 0),
        missing_by_status={group: dict.fromkeys(FLIGHT_COLUMNS, 0) for group in GROUPS},
    )

    for chunk in pd.read_csv(
        path,
        usecols=list(FLIGHT_COLUMNS),
        dtype="string",
        keep_default_na=False,
        encoding="utf-8-sig",
        chunksize=chunk_size,
    ):
        if chunk.empty:
            continue

        statuses = classify_status_flags(chunk["Cancelled"], chunk["Diverted"])
        blanks = chunk.apply(lambda column: column.str.strip().eq(""))
        result.total_rows += len(chunk)

        for group in GROUPS:
            mask = statuses.eq(group)
            result.status_counts[group] += int(mask.sum())
            group_blanks = blanks.loc[mask].sum()

            for column in FLIGHT_COLUMNS:
                result.missing_by_status[group][column] += int(group_blanks[column])

    return result
