"""Alternate conversion strategies for timing against the shared Silver writer."""

import json
from collections.abc import Iterator
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc

from aeroflow.validation.silver_rows import ENCODER, Minutes, Record, fast_row
from aeroflow.validation.silver_rows import transform as convert
from aeroflow.validation.silver_schema import TIME_FIELDS


def arrow_minutes(values: list[str]) -> list[int | None]:
    """Convert a column of canonical HHMM values with Arrow integer kernels."""
    text = pa.array(values, type=pa.string())
    valid = pc.match_substring_regex(text, r"^(?:[01][0-9]|2[0-3])[0-5][0-9]$|^2400$")
    hhmm = pc.cast(pc.if_else(valid, text, None), pa.int32())
    hours = pc.divide(hhmm, pa.scalar(100, type=pa.int32()))
    return list(pc.subtract(hhmm, pc.multiply(hours, 40)).to_pylist())


def transform(
    header: list[str],
    rows: tuple[list[str], ...],
    start: int,
    digest: str,
    *,
    numeric: str,
    encoder: bool,
) -> Iterator[tuple[bytes, str | None, Record]]:

    times: Iterator[Minutes] | None = None
    if numeric == "arrow":
        columns = []
        for name in TIME_FIELDS:
            pos = header.index(name)
            columns.append(
                arrow_minutes([r[pos] for r in rows if len(r) == len(header)])
            )
        times = zip(*columns, strict=True)

    def normalize(raw: dict[str, str], n: int, sha: str) -> Record | None:
        if numeric == "default":
            return None
        return fast_row(raw, n, sha, next(times) if times is not None else None)

    def dumps(fields: list[Any]) -> str:
        return json.dumps(fields, ensure_ascii=False, separators=(",", ":"))

    yield from convert(
        header,
        rows,
        start,
        digest,
        normalize=normalize,
        encode=ENCODER.encode if encoder else dumps,
    )
