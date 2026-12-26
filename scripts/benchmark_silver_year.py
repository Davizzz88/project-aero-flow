"""Run the annual pipeline with a process-local, bounded Silver v7 writer."""

import argparse
import sqlite3
from collections.abc import Iterator
from contextlib import ExitStack, closing, contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from time import perf_counter
from unittest.mock import patch

import psutil

from aeroflow.contract_versions import CURRENT_SILVER_VERSION
from aeroflow.infrastructure.checksum import calculate_sha256
from aeroflow.infrastructure.observability import event
from aeroflow.infrastructure.operations import checkpoint
from aeroflow.infrastructure.runs import publish_directory, staging_directory
from aeroflow.validation import silver
from aeroflow.validation.profile import FLIGHT_COLUMNS
from scripts.benchmark_silver_indexes import SetIndex, SQLiteIndex
from scripts.benchmark_silver_variants import VARIANTS, RowIndex, write_rows
from scripts.benchmark_year import benchmark, save


@dataclass(frozen=True)
class Limits:
    rows: int = 700_000
    rss_mib: int = 512

    def __post_init__(self) -> None:
        if min(self.rows, self.rss_mib) <= 0:
            raise ValueError("Expected positive row and RSS limits")


class BatchIndex:
    """Migrate both sets before the next block. Keep the original SQLite schema."""

    def __init__(self, stage: Path, stack: ExitStack, limits: Limits):
        self.path = stage / "duplicates.sqlite3"
        self.stack = stack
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
        db = self.stack.enter_context(closing(sqlite3.connect(self.path)))
        disk = SQLiteIndex(db, "default")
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


@contextmanager
def experiment(root: Path, limits: Limits) -> Iterator[list[dict[str, object]]]:
    """Scope the replacement to this CLI process and its own Silver directory."""
    if CURRENT_SILVER_VERSION != "7":
        raise ValueError("This experiment targets Silver v7")
    target = (root / "silver").resolve()
    original = silver._build_batch
    reports: list[dict[str, object]] = []

    def build(
        source: Path, destination: Path, digest: str, stage: Path, batch_size: int
    ) -> dict[str, int]:
        if destination.parent.resolve() != target:
            return original(source, destination, digest, stage, batch_size)
        with staging_directory(stage):
            with ExitStack() as stack:
                index = BatchIndex(stage, stack, limits)
                counts = write_rows(
                    source,
                    stage,
                    digest,
                    VARIANTS["fast"],
                    index.select,
                    batch_size=batch_size,
                    progress=checkpoint,
                )
                rss = max(index.peak_rss, index.process.memory_info().rss)
                spill_bytes = (
                    index.path.stat().st_size if index.spill_reason != "none" else 0
                )
            if index.spill_reason != "none":
                index.path.unlink()
            if counts["input"] != counts["silver"] + counts["quarantine"]:
                raise RuntimeError("Record counts do not reconcile")
            if calculate_sha256(source) != digest:
                raise ValueError("Bronze object changed during Silver processing")
            save(
                stage / "manifest.json",
                {
                    "contract_version": CURRENT_SILVER_VERSION,
                    "source_sha256": digest,
                    "created_at_utc": datetime.now(UTC).isoformat(),
                    "counts": counts,
                    "selected_columns": list(FLIGHT_COLUMNS),
                    "artifacts_sha256": {
                        name: calculate_sha256(stage / name)
                        for name in ("silver.parquet", "quarantine.parquet")
                    },
                },
            )
            silver.verify_silver(stage, digest)
            publish_directory(stage, destination)
            reports.append(
                {
                    "source_sha256": digest,
                    "counts": counts,
                    "spill_reason": index.spill_reason,
                    "spill_rows": index.spill_rows,
                    "spill_seconds": index.spill_seconds,
                    "spill_bytes": spill_bytes,
                    "sampled_rss_bytes": rss,
                }
            )
            return counts

    with patch.object(silver, "_build_batch", build):
        yield reports


def run(directory: Path, root: Path, year: int, repeat: int, limits: Limits) -> None:
    with experiment(root, limits) as builds:
        benchmark(directory, root, year, repeat)
    if len(builds) != 12 or len({b["source_sha256"] for b in builds}) != 12:
        raise ValueError(
            "Expected exactly twelve fresh Silver builds and none on replay"
        )
    save(
        root / "silver-experiment.json",
        {
            "variant": "fast",
            "alternatives": [5, 6, 7],
            "limits": asdict(limits),
            "builds": builds,
        },
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--year", type=int, default=2025)
    parser.add_argument("--repeat", type=int, default=5)
    parser.add_argument("--max-rows", type=int, default=Limits.rows)
    parser.add_argument("--rss-mib", type=int, default=Limits.rss_mib)
    args = parser.parse_args()
    run(
        args.inputs,
        args.output,
        args.year,
        args.repeat,
        Limits(args.max_rows, args.rss_mib),
    )
