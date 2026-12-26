"""Choose exact row lookup once per verified batch and preserve first occurrence."""

import hashlib
import json
import sqlite3
from collections.abc import Iterator, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import date
from itertools import combinations
from pathlib import Path
from time import perf_counter
from typing import Any, BinaryIO, Literal, Protocol

import pyarrow.compute as pc
import pyarrow.parquet as pq

from aeroflow.infrastructure.observability import event


@dataclass(frozen=True)
class SilverEvidence:
    """Accepted rows and duplicate count from a verified Silver manifest."""

    path: Path
    digest: str
    rows: int
    duplicates: int


@dataclass(frozen=True)
class Coverage:
    decision: Literal["disjoint", "shared_date", "internal_duplicate", "incomplete"]
    distinct_dates: int
    overlapping_pairs: int

    @property
    def index(self) -> Literal["direct", "compact"]:
        return "direct" if self.decision == "disjoint" else "compact"


def check_coverage(sources: Sequence[SilverEvidence]) -> Coverage:
    """Exact copies must share a date. Only Silver can rule out internal copies."""
    dates: list[set[date]] = []
    duplicates = False
    if not sources:
        return Coverage("incomplete", 0, 0)
    for source in sources:
        days: set[date] = set()
        rows = 0
        duplicates |= source.duplicates > 0
        with pq.ParquetFile(source.path) as parquet:
            for batch in parquet.iter_batches(
                columns=["FlightDate", "is_exact_duplicate", "source_sha256"]
            ):
                if pc.unique(batch.column("source_sha256")).to_pylist() != [
                    source.digest
                ]:
                    raise ValueError("Silver record provenance mismatch")
                if any(col.null_count for col in batch.columns):
                    return Coverage("incomplete", 0, 0)
                days.update(pc.unique(batch.column("FlightDate")).to_pylist())
                duplicates |= bool(pc.any(batch.column("is_exact_duplicate")).as_py())
                rows += batch.num_rows
        if rows != source.rows or not days:
            return Coverage("incomplete", 0, 0)
        dates.append(days)
    overlaps = sum(not a.isdisjoint(b) for a, b in combinations(dates, 2))
    distinct = len(set.union(*dates))
    if duplicates:
        return Coverage("internal_duplicate", distinct, overlaps)
    return Coverage("shared_date" if overlaps else "disjoint", distinct, overlaps)


class RowIndex(Protocol):
    def find_or_add(
        self, digest: bytes, raw: bytes, source: str, row: int
    ) -> tuple[str, int] | None:
        """Return the first source and row for an exact copy, or store a new row."""
        ...


class CompactIndex:
    """Store each distinct payload once. A hash only identifies candidates."""

    def __init__(self, db: sqlite3.Connection, payload: BinaryIO):
        self.db = db
        self.payload = payload
        self.end = 0
        self.read_bytes = 0
        self.comparisons = 0
        self._reading = False
        db.execute(
            "CREATE TABLE seen (pos INTEGER PRIMARY KEY, hash BLOB NOT NULL, "
            "size INTEGER NOT NULL, source TEXT NOT NULL, row INTEGER NOT NULL)"
        )
        db.execute("CREATE INDEX by_hash ON seen(hash)")

    def find_or_add(
        self, digest: bytes, raw: bytes, source: str, row: int
    ) -> tuple[str, int] | None:
        candidates = self.db.execute(
            "SELECT pos, size, source, row FROM seen WHERE hash=?", (digest,)
        )
        for pos, size, original_source, ordinal in candidates:
            self._reading = True
            self.payload.seek(pos)
            stored = self.payload.read(size)
            if len(stored) != size:
                raise ValueError("Truncated compact index payload")
            self.read_bytes += size
            self.comparisons += 1
            if stored == raw:
                return original_source, ordinal

        if self._reading:
            self.payload.seek(self.end)
            self._reading = False
        if self.payload.write(raw) != len(raw):
            raise OSError("Incomplete compact index write")
        self.db.execute(
            "INSERT INTO seen VALUES (?, ?, ?, ?, ?)",
            (self.end, digest, len(raw), source, row),
        )
        self.end += len(raw)
        return None


@contextmanager
def batch_index(
    stage: Path, sources: Sequence[SilverEvidence]
) -> Iterator[CompactIndex | None]:
    """Keep scratch files in the unpublished stage, including on interruption."""
    start = perf_counter()
    coverage = check_coverage(sources)
    elapsed = perf_counter() - start
    index = None
    if coverage.index == "direct":
        yield None
    else:
        database = stage / "seen.sqlite3"
        payload = stage / "rows.bin"
        with closing(sqlite3.connect(database)) as db, payload.open("x+b") as stream:
            index = CompactIndex(db, stream)
            yield index
        database.unlink()
        payload.unlink()
    event(
        "gold.deduplication",
        index=coverage.index,
        decision=coverage.decision,
        coverage_seconds=elapsed,
        distinct_dates=coverage.distinct_dates,
        overlapping_pairs=coverage.overlapping_pairs,
        comparisons=index.comparisons if index else 0,
        payload_bytes=index.end if index else 0,
        payload_read_bytes=index.read_bytes if index else 0,
    )


def lineage_record(
    index: RowIndex | None,
    record: dict[str, Any],
    values: list[str],
    indices: list[int],
) -> dict[str, Any]:
    if len(values) != len(indices):
        raise ValueError("Accepted row has inconsistent field count")
    source, row = record["source_sha256"], record["source_row"]
    winner = None
    if index is not None:
        raw = json.dumps(
            [values[i] for i in indices], ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
        winner = index.find_or_add(hashlib.sha256(raw).digest(), raw, source, row)
        if winner is not None:
            source, row = winner
    return dict(
        record,
        retained=winner is None,
        retained_source_sha256=source,
        retained_source_row=row,
    )
