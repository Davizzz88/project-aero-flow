import json
import math
import re
from decimal import Decimal, InvalidOperation
from typing import Any

import pyarrow as pa

from aeroflow.validation import silver_v7_field_rules
from aeroflow.validation.silver_v7_field_rules import (
    parse_airport_id,
    parse_flight_date,
)

AIRPORT_ID_FIELDS = ("OriginAirportID", "DestAirportID")
MAX_AIRPORT_ID = silver_v7_field_rules.MAX_AIRPORT_ID
STRING_FIELDS = (
    "Reporting_Airline",
    "Flight_Number_Reporting_Airline",
    "Tail_Number",
    "Origin",
    "Dest",
    "CancellationCode",
)
TIME_FIELDS = ("CRSDepTime", "DepTime", "CRSArrTime", "ArrTime")
DELAY_FIELDS = ("DepDelay", "ArrDelay", "LateAircraftDelay")
FLAG_FIELDS = ("Cancelled", "Diverted", "DivReachedDest")
REQUIRED_STRINGS = (
    "Reporting_Airline",
    "Flight_Number_Reporting_Airline",
    "Origin",
    "Dest",
)

SILVER_SCHEMA = pa.schema(
    [
        pa.field("source_row", pa.int64(), nullable=False),
        pa.field("source_sha256", pa.string(), nullable=False),
        pa.field("is_exact_duplicate", pa.bool_(), nullable=False),
        pa.field("candidate_flight_key", pa.string(), nullable=False),
        pa.field("is_candidate_key_repeated", pa.bool_(), nullable=False),
        pa.field("FlightDate", pa.date32(), nullable=False),
        *[pa.field(name, pa.int64(), nullable=False) for name in AIRPORT_ID_FIELDS],
        *[
            pa.field(name, pa.string(), nullable=name not in REQUIRED_STRINGS)
            for name in STRING_FIELDS
        ],
        *[
            pa.field(
                name + "_minutes",
                pa.int16(),
                nullable=name not in ("CRSDepTime", "CRSArrTime"),
            )
            for name in TIME_FIELDS
        ],
        *[pa.field(name, pa.float64()) for name in DELAY_FIELDS],
        *[
            pa.field(name, pa.int8(), nullable=name == "DivReachedDest")
            for name in FLAG_FIELDS
        ],
    ]
)
QUARANTINE_SCHEMA = pa.schema(
    [
        pa.field("source_row", pa.int64(), nullable=False),
        pa.field("source_sha256", pa.string(), nullable=False),
        pa.field("is_exact_duplicate", pa.bool_(), nullable=False),
        pa.field("candidate_flight_key", pa.string()),
        pa.field("is_candidate_key_repeated", pa.bool_()),
        pa.field("raw_values_json", pa.string(), nullable=False),
        pa.field("reasons", pa.list_(pa.string()), nullable=False),
    ]
)


def _number(value: str) -> Decimal | None:
    if not value.strip():
        return None

    try:
        result = Decimal(value.strip())
    except InvalidOperation:
        return None

    return result if result.is_finite() else None


def validate_row(
    raw: dict[str, str], source_row: int, digest: str
) -> tuple[dict[str, Any], list[str]]:
    """Normalize selected values and return every detected issue; never mutate input."""
    reasons: list[str] = []
    result: dict[str, Any] = {"source_row": source_row, "source_sha256": digest}
    result["FlightDate"] = parse_flight_date(raw["FlightDate"])

    if result["FlightDate"] is None:
        reasons.append("FlightDate:missing_or_invalid_date")

    for name in AIRPORT_ID_FIELDS:
        result[name] = parse_airport_id(raw[name])

        if result[name] is None:
            reasons.append(f"{name}:missing_or_invalid_airport_id")

    for name in STRING_FIELDS:
        value = raw[name].strip()
        result[name] = value.upper() if value else None

        if not value and name in REQUIRED_STRINGS:
            reasons.append(f"{name}:missing")

    for name in TIME_FIELDS:
        value = raw[name].strip()
        number = _number(value)
        minutes = None

        if value:
            if (
                re.fullmatch(r"[0-9]{1,4}(?:\.0+)?", value)
                and number is not None
                and number == number.to_integral_value()
                and 0 <= number <= 2400
            ):
                hhmm = int(number)
                hour, minute = divmod(hhmm, 100)

                if (hour < 24 and minute < 60) or hhmm == 2400:
                    minutes = 1440 if hhmm == 2400 else hour * 60 + minute

            if minutes is None:
                reasons.append(f"{name}:invalid_time")

        elif name in ("CRSDepTime", "CRSArrTime"):
            reasons.append(f"{name}:missing")

        result[name + "_minutes"] = minutes

    for name in DELAY_FIELDS:
        value = raw[name].strip()
        number = _number(value)
        converted = float(number) if number is not None else None

        if value and (
            converted is None
            or not math.isfinite(converted)
            or (converted == 0.0 and number is not None and number != 0)
        ):
            reasons.append(f"{name}:invalid_number")
            converted = None

        result[name] = converted

    for name in FLAG_FIELDS:
        value = raw[name].strip()
        number = _number(value)

        if not value and name == "DivReachedDest":
            result[name] = None

        elif number not in (Decimal(0), Decimal(1)):
            result[name] = None
            reasons.append(f"{name}:missing_or_invalid_flag")

        else:
            result[name] = number

    reasons.extend(operation_issues(result))
    return result, reasons


def operation_issues(result: dict[str, Any]) -> list[str]:
    """Apply the same cross-field rules to canonical and noncanonical input."""
    reasons: list[str] = []
    if result.get("Cancelled") == 1 and result.get("Diverted") == 1:
        reasons.append("Cancelled_Diverted:requires_review")

    if result.get("Diverted") == 1 and result.get("ArrDelay") is not None:
        reasons.append("ArrDelay:unexpected_for_diverted_flight")

    if result.get("LateAircraftDelay") is not None and result["LateAircraftDelay"] < 0:
        reasons.append("LateAircraftDelay:negative")

    return reasons


def quarantine_row(
    raw: dict[str, Any], row_number: int, digest: str, reasons: list[str]
) -> dict[str, Any]:
    return {
        "source_row": row_number,
        "source_sha256": digest,
        "raw_values_json": json.dumps(raw, ensure_ascii=False),
        "reasons": reasons,
    }
