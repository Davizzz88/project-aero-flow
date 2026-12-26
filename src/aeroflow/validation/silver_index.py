"""Per-source exact and candidate indexes. Discard scratch storage after the batch."""

import sqlite3
from dataclasses import dataclass
from pathlib import Path
from time import perf_counter

import psutil

from aeroflow.infrastructure.observability import event


class SQLiteIndex:
    def __init__(self, db: sqlite3.Connection):
        self.db = db
        db.execute("CREATE TABLE seen (digest BLOB PRIMARY KEY)")
        db.execute("CREATE TABLE candidate_keys (digest TEXT PRIMARY KEY)")

    def check(self, digest: bytes, key: str | None) -> tuple[bool, bool | None]:
        duplicate = (
            self.db.execute("INSERT OR IGNORE INTO seen VALUES (?)", (digest,)).rowcount
            == 0
        )
        repeated = None
        if key is not None:
            repeated = (
                self.db.execute(
                    "INSERT OR IGNORE INTO candidate_keys VALUES (?)", (key,)
                ).rowcount
                == 0
            )
        return duplicate, repeated


class SetIndex:
    def __init__(self) -> None:
        self.seen: set[bytes] = set()
        self.candidates: set[str] = set()

    def check(self, digest: bytes, key: str | None) -> tuple[bool, bool | None]:
        duplicate = digest in self.seen
        self.seen.add(digest)
        repeated = None
        if key is not None:
            repeated = key in self.candidates
            self.candidates.add(key)
        return duplicate, repeated


type RowIndex = SetIndex | SQLiteIndex


@dataclass(frozen=True)
class Limits:
    rows: int = 700_000
    rss_mib: int = 512

    def __post_init__(self) -> None:
        if min(self.rows, self.rss_mib) <= 0:
            raise ValueError("Expected positive row and RSS limits")


class BatchIndex:
    """Migrate both sets before the next block. Keep the original SQLite schema."""

    def __init__(self, stage: Path, limits: Limits = Limits()):
        self.path = stage / "duplicates.sqlite3"
        self.db: sqlite3.Connection | None = None
        self.spill_bytes = 0
        self.limits = limits
        self.process = psutil.Process()
        self.index: RowIndex = SetIndex()
        self.spill_reason = "none"
        self.peak_rss = 0
        self.spill_rows = 0
        self.spill_seconds = 0.0

    def select(self, rows: int, size: int) -> RowIndex:
        rss = self.process.memory_info().rss
        self.peak_rss = max(self.peak_rss, rss)
        if isinstance(self.index, SQLiteIndex):
            return self.index
        if rows + size > self.limits.rows:
            self.spill_reason = "rows"
        elif rss >= self.limits.rss_mib * 1024**2:
            self.spill_reason = "rss"
        else:
            return self.index

        started = perf_counter()
        db = self.db = sqlite3.connect(self.path)
        disk = SQLiteIndex(db)
        db.executemany("INSERT INTO seen VALUES (?)", ((v,) for v in self.index.seen))
        db.executemany(
            "INSERT INTO candidate_keys VALUES (?)",
            ((v,) for v in self.index.candidates),
        )
        self.index = disk
        self.spill_rows = rows
        self.spill_seconds = perf_counter() - started
        event(
            "silver.index_spill",
            reason=self.spill_reason,
            processed_rows=rows,
            rss_bytes=rss,
        )
        return disk

    def close(self) -> None:
        if self.db is not None:
            try:
                self.spill_bytes = self.path.stat().st_size
            finally:
                self.db.close()
            self.path.unlink()
