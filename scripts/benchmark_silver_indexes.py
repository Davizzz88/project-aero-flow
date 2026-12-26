"""Replay verified Silver v7 flags in fresh processes with alternative storage."""

import argparse
import multiprocessing
import platform
import sqlite3
import sys
from collections.abc import Iterator
from concurrent.futures import ProcessPoolExecutor
from contextlib import closing, nullcontext
from pathlib import Path
from statistics import median
from struct import Struct
from tempfile import TemporaryDirectory
from time import perf_counter, process_time
from typing import Any

import psutil

from aeroflow.contract_versions import CURRENT_SILVER_VERSION
from aeroflow.ingestion.bronze import verify_bronze
from aeroflow.validation.silver import verify_silver
from scripts.benchmark_silver import Keys, load_keys
from scripts.benchmark_year import save

# Fixed-width scratch records preserve the 32-byte digest and 64-character key.
# An empty candidate denotes an ineligible row. No source fields are persisted.
RECORD = Struct("<32s64s??")
MODES = ("default", "cache32", "cache128", "sets")


class SQLiteIndex:
    def __init__(self, db: sqlite3.Connection, mode: str):
        self.db = db
        if mode in ("cache32", "cache128"):
            db.execute(
                "PRAGMA cache_size = -32768"
                if mode == "cache32"
                else "PRAGMA cache_size = -131072"
            )
        elif mode != "default":
            raise ValueError("Invalid cache mode")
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


def replay(path: Path) -> Iterator[Keys]:
    with path.open("rb") as stream:
        while chunk := stream.read(8192 * RECORD.size):
            for digest, encoded, duplicate, repeated in RECORD.iter_unpack(chunk):
                key = encoded.rstrip(b"\0").decode("ascii") or None
                yield Keys(digest, key, duplicate, repeated if key else None)


def peak_rss() -> int:
    if sys.platform == "win32":
        return int(psutil.Process().memory_info().peak_wset)
    import resource

    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return int(rss if sys.platform == "darwin" else rss * 1024)


def trial(path: Path, mode: str, count: int) -> dict[str, Any]:
    proc = psutil.Process()
    with (
        TemporaryDirectory(dir=path.parent) as work,
        (
            nullcontext(None)
            if mode == "sets"
            else closing(sqlite3.connect(Path(work) / "duplicates.sqlite3"))
        ) as db,
    ):
        index = SetIndex() if db is None else SQLiteIndex(db, mode)
        before = proc.io_counters()
        cpu = process_time()
        start = perf_counter()
        n = 0
        for n, row in enumerate(replay(path), 1):
            if index.check(row.digest, row.candidate) != (row.duplicate, row.repeated):
                raise ValueError(f"Silver flags differ at row {n}")
        elapsed = perf_counter() - start
        consumed = process_time() - cpu
        after = proc.io_counters()
        if n != count:
            raise ValueError("Truncated key replay")
        return {
            "wall_seconds": elapsed,
            "cpu_seconds": consumed,
            "peak_rss_bytes": peak_rss(),
            "read_bytes": after.read_bytes - before.read_bytes,
            "write_bytes": after.write_bytes - before.write_bytes,
            "temporary_bytes": sum(p.stat().st_size for p in Path(work).iterdir()),
            "cache_kib": -db.execute("PRAGMA cache_size").fetchone()[0] if db else 0,
        }


def benchmark(source: Path, output: Path, repeat: int) -> None:
    if repeat < 1:
        raise ValueError("Expected at least one round")
    digest = verify_bronze(source)
    folder = source.parent.parent / "silver" / f"{digest}-v{CURRENT_SILVER_VERSION}"
    reference = verify_silver(folder, digest)
    output.mkdir(parents=True, exist_ok=False)
    results: list[dict[str, Any]] = []
    with TemporaryDirectory(dir=output) as work:
        fixture = Path(work) / "keys.bin"
        rows, _ = load_keys(source, folder)
        with fixture.open("xb") as stream:
            for row in rows:
                stream.write(
                    RECORD.pack(
                        row.digest,
                        (row.candidate or "").encode("ascii"),
                        row.duplicate,
                        row.repeated,
                    )
                )
        del rows
        if (
            verify_bronze(source) != digest
            or verify_silver(folder, digest) != reference
        ):
            raise ValueError("Input changed")
        count = reference["counts"]["input"]
        for i in range(repeat):
            shift = i % len(MODES)
            result = {}
            for mode in MODES[shift:] + MODES[:shift]:
                with ProcessPoolExecutor(
                    1, mp_context=multiprocessing.get_context("spawn")
                ) as pool:
                    result[mode] = pool.submit(trial, fixture, mode, count).result()
                print(i + 1, mode, round(result[mode]["wall_seconds"], 3), flush=True)
            results.append(result)
    save(
        output / "indexes.json",
        {
            "source_sha256": digest,
            "counts": reference["counts"],
            "sqlite": sqlite3.sqlite_version,
            "python": platform.python_version(),
            "rounds": results,
            "medians": {
                mode: {
                    field: median(r[mode][field] for r in results)
                    for field in results[0][mode]
                }
                for mode in MODES
            },
        },
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--repeat", type=int, default=4)
    args = parser.parse_args()
    benchmark(args.source, args.output, args.repeat)
