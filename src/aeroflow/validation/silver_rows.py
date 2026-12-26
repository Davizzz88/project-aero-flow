"""Canonical BTS conversions with Silver v7 validation for every other input."""

import hashlib
import json
import re
from collections.abc import Callable, Iterator
from functools import lru_cache
from typing import Any

from aeroflow.validation.silver_schema import (
    AIRPORT_ID_FIELDS,
    DELAY_FIELDS,
    FLAG_FIELDS,
    REQUIRED_STRINGS,
    STRING_FIELDS,
    TIME_FIELDS,
    operation_issues,
    quarantine_row,
    validate_row,
)
from aeroflow.validation.silver_v7_field_rules import (
    parse_airport_id,
    parse_flight_date,
)

type Record = dict[str, Any]
type Minutes = tuple[int | None, ...]
ENCODER = json.JSONEncoder(ensure_ascii=False, separators=(",", ":"))
DELAY = re.compile(r"-?[0-9]{1,6}(?:\.0+)?")
FLAGS = {"0": 0, "0.00": 0, "1": 1, "1.00": 1, "": None}


@lru_cache(maxsize=4096)
def minutes(text: str) -> int | None:
    if len(text) != 4 or not text.isascii() or not text.isdigit():
        return None
    h, m = divmod(int(text), 100)
    return h * 60 + m if (h < 24 and m < 60) or (h, m) == (24, 0) else None


@lru_cache(maxsize=4096)
def delay(text: str) -> float | None:
    return float(text) if DELAY.fullmatch(text) else None


def fast_row(
    raw: dict[str, str], n: int, digest: str, times: Minutes | None = None
) -> Record | None:
    """Fast path for common valid BTS formats. Silver owns every rejection."""
    result: Record = {
        "source_row": n,
        "source_sha256": digest,
        "FlightDate": parse_flight_date(raw["FlightDate"]),
    }
    if result["FlightDate"] is None:
        return None
    for name in AIRPORT_ID_FIELDS:
        result[name] = parse_airport_id(raw[name])
        if result[name] is None:
            return None
    for name in STRING_FIELDS:
        result[name] = raw[name].strip().upper() or None
        if name in REQUIRED_STRINGS and result[name] is None:
            return None
    if times is None:
        times = tuple(
            minutes(raw[k]) if len(raw[k]) == 4 else None for k in TIME_FIELDS
        )
    for name, value in zip(TIME_FIELDS, times, strict=True):
        if value is None and (raw[name] or name.startswith("CRS")):
            return None
        result[name + "_minutes"] = value
    for name in DELAY_FIELDS:
        # Keep unusually long CSV fields out of the process-wide cache.
        if len(raw[name]) > 16:
            return None
        amount = delay(raw[name])
        if raw[name] and amount is None:
            return None
        result[name] = amount
    for name in FLAG_FIELDS:
        flag = FLAGS.get(raw[name])
        if flag is None and (raw[name] or name != "DivReachedDest"):
            return None
        result[name] = flag
    if operation_issues(result):
        return None
    return result


def candidate_key(
    row: Record, encode: Callable[[list[Any]], str] = ENCODER.encode
) -> str | None:
    fields = [
        row[k]
        for k in (
            "FlightDate",
            "Reporting_Airline",
            "Flight_Number_Reporting_Airline",
            "Origin",
            "Dest",
            "CRSDepTime_minutes",
        )
    ]
    if None in fields:
        return None
    fields[0] = fields[0].isoformat()
    return hashlib.sha256(encode(fields).encode()).hexdigest()


def transform(
    header: list[str],
    rows: tuple[list[str], ...],
    start: int,
    digest: str,
    *,
    normalize: Callable[[dict[str, str], int, str], Record | None] = fast_row,
    encode: Callable[[list[Any]], str] = ENCODER.encode,
) -> Iterator[tuple[bytes, str | None, Record]]:
    """Emit both identities and one accepted or quarantined row per source row."""
    for n, values in enumerate(rows, start):
        text = encode(values)
        row_hash = hashlib.sha256(text.encode()).digest()
        if len(values) != len(header):
            yield (
                row_hash,
                None,
                quarantine_row(
                    {"header": header, "values": values},
                    n,
                    digest,
                    ["row:column_count_mismatch"],
                ),
            )
            continue
        raw = dict(zip(header, values, strict=True))
        normalized = normalize(raw, n, digest)
        if normalized is None:
            normalized, reasons = validate_row(raw, n, digest)
            record = quarantine_row(raw, n, digest, reasons) if reasons else normalized
        else:
            record = normalized
        key = candidate_key(normalized, encode)
        yield row_hash, key, record
