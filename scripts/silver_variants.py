"""Benchmark-only Silver v7 row transformations. Fall back on noncanonical values."""

import hashlib
import json
import re
from collections.abc import Iterator
from functools import lru_cache
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from aeroflow.validation.silver import _candidate_key
from aeroflow.validation.silver_schema import (
    AIRPORT_ID_FIELDS,
    DELAY_FIELDS,
    FLAG_FIELDS,
    REQUIRED_STRINGS,
    STRING_FIELDS,
    TIME_FIELDS,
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


def arrow_minutes(values: list[str]) -> list[int | None]:
    """Convert a column of canonical HHMM values with Arrow integer kernels."""
    text = pa.array(values, type=pa.string())
    valid = pc.match_substring_regex(text, r"^(?:[01][0-9]|2[0-3])[0-5][0-9]$|^2400$")
    hhmm = pc.cast(pc.if_else(valid, text, None), pa.int32())
    hours = pc.divide(hhmm, pa.scalar(100, type=pa.int32()))
    return list(pc.subtract(hhmm, pc.multiply(hours, 40)).to_pylist())


def fast_row(raw: dict[str, str], n: int, digest: str, times: Minutes) -> Record | None:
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
    for name, value in zip(TIME_FIELDS, times, strict=True):
        if value is None and (raw[name] or name.startswith("CRS")):
            return None
        result[name + "_minutes"] = value
    for name in DELAY_FIELDS:
        amount = delay(raw[name])
        if raw[name] and amount is None:
            return None
        result[name] = amount
    for name in FLAG_FIELDS:
        flag = FLAGS.get(raw[name])
        if flag is None and (raw[name] or name != "DivReachedDest"):
            return None
        result[name] = flag
    if (
        (result["Cancelled"] and result["Diverted"])
        or (result["Diverted"] and result["ArrDelay"] is not None)
        or (result["LateAircraftDelay"] or 0) < 0
    ):
        return None
    return result


def encoded_key(row: Record) -> str | None:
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
    return hashlib.sha256(ENCODER.encode(fields).encode()).hexdigest()


def transform(
    header: list[str],
    rows: tuple[list[str], ...],
    start: int,
    digest: str,
    *,
    numeric: str,
    encoder: bool,
) -> Iterator[tuple[bytes, str | None, Record]]:
    """Emit the two lookup keys and exactly one accepted or quarantine record."""
    times: Iterator[Minutes] | None = None
    if numeric == "arrow":
        columns = []
        for name in TIME_FIELDS:
            pos = header.index(name)
            columns.append(
                arrow_minutes([r[pos] if len(r) == len(header) else "" for r in rows])
            )
        times = zip(*columns, strict=True)
    for n, values in enumerate(rows, start):
        converted = next(times) if times is not None else None
        text = (
            ENCODER.encode(values)
            if encoder
            else json.dumps(values, ensure_ascii=False, separators=(",", ":"))
        )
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
        normalized = None
        if numeric != "default":
            if converted is None:
                converted = tuple(minutes(raw[k]) for k in TIME_FIELDS)
            normalized = fast_row(raw, n, digest, converted)
        if normalized is None:
            normalized, reasons = validate_row(raw, n, digest)
            record = quarantine_row(raw, n, digest, reasons) if reasons else normalized
        else:
            record = normalized
        key = encoded_key(normalized) if encoder else _candidate_key(normalized)
        yield row_hash, key, record
