"""Profile a verified Silver rebuild and isolate its two per-source SQLite indexes."""

import argparse
import cProfile
import csv
import hashlib
import json
import platform
import sqlite3
from collections.abc import Iterator
from contextlib import closing
from heapq import merge
from operator import itemgetter
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter, process_time
from typing import Any, Literal, NamedTuple

import psutil
import pyarrow.parquet as pq

from aeroflow.contract_versions import CURRENT_SILVER_VERSION
from aeroflow.ingestion.bronze import verify_bronze
from aeroflow.validation.silver import (
    build_silver,
    read_flight_header,
    verify_silver,
)
from aeroflow.validation.silver_rows import candidate_key
from aeroflow.validation.silver_schema import validate_row
from scripts.benchmark_year import save

type Mode = Literal["control", "exact", "candidate", "both"]
MODES: tuple[Mode, ...] = ("control", "exact", "candidate", "both")
WINDOW = 100_000


class Keys(NamedTuple):
    digest: bytes
    candidate: str | None
    duplicate: bool
    repeated: bool | None


def flags(path: Path) -> Iterator[dict[str, Any]]:
    columns = [
        "source_sha256",
        "source_row",
        "candidate_flight_key",
        "is_exact_duplicate",
        "is_candidate_key_repeated",
    ]
    with pq.ParquetFile(path) as parquet:
        for batch in parquet.iter_batches(columns=columns):
            yield from batch.to_pylist()


def load_keys(source: Path, batch: Path) -> tuple[list[Keys], dict[str, float]]:
    """Time key preparation separately, excluding CSV and Parquet I/O."""
    records = merge(
        flags(batch / "silver.parquet"),
        flags(batch / "quarantine.parquet"),
        key=itemgetter("source_row"),
    )
    rows = []
    digest = source.stem
    exact_time = mapping_time = validation_time = candidate_time = 0.0
    with source.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.reader(stream, strict=True)
        header = read_flight_header(reader)
        for i, (values, row) in enumerate(zip(reader, records, strict=True), start=1):
            if row["source_row"] != i or row["source_sha256"] != digest:
                raise ValueError("Silver provenance differs from Bronze")
            start = perf_counter()
            raw = json.dumps(values, ensure_ascii=False, separators=(",", ":"))
            row_hash = hashlib.sha256(raw.encode()).digest()
            exact_time += perf_counter() - start
            candidate = None
            if len(values) == len(header):
                start = perf_counter()
                fields = dict(zip(header, values, strict=True))
                mapped = perf_counter()
                normalized, _ = validate_row(fields, i, digest)
                validated = perf_counter()
                candidate = candidate_key(normalized)
                candidate_time += perf_counter() - validated
                validation_time += validated - mapped
                mapping_time += mapped - start
            if candidate != row["candidate_flight_key"]:
                raise ValueError(f"Candidate key mismatch at row {i}")
            repeated = row["is_candidate_key_repeated"]
            if (candidate is None) != (repeated is None):
                raise ValueError("Candidate eligibility differs from its flag")
            rows.append(Keys(row_hash, candidate, row["is_exact_duplicate"], repeated))
    if not rows:
        raise ValueError("Expected a nonempty source")
    return rows, {
        "exact_json_hash": exact_time,
        "map_fields": mapping_time,
        "validate_row": validation_time,
        "candidate_key": candidate_time,
    }


def measure(rows: list[Keys], mode: Mode, output: Path) -> dict[str, Any]:
    """Use production schema, SQL, insertion order and uncommitted transaction."""
    exact = mode in ("exact", "both")
    candidate = mode in ("candidate", "both")
    proc = psutil.Process()
    with (
        TemporaryDirectory(dir=output) as work,
        closing(sqlite3.connect(Path(work) / "duplicates.sqlite3")) as db,
    ):
        if exact:
            db.execute("CREATE TABLE seen (digest BLOB PRIMARY KEY)")
        if candidate:
            db.execute("CREATE TABLE candidate_keys (digest TEXT PRIMARY KEY)")
        windows = []
        before = proc.io_counters()
        cpu = process_time()
        start = mark = perf_counter()
        for i, (digest, key, duplicate, repeated) in enumerate(rows, start=1):
            if exact:
                result = db.execute("INSERT OR IGNORE INTO seen VALUES (?)", (digest,))
                if (result.rowcount == 0) != duplicate:
                    raise ValueError(f"Exact flag mismatch at row {i}")
            if candidate and key is not None:
                result = db.execute(
                    "INSERT OR IGNORE INTO candidate_keys VALUES (?)", (key,)
                )
                if (result.rowcount == 0) != repeated:
                    raise ValueError(f"Candidate flag mismatch at row {i}")
            if i % WINDOW == 0:
                now = perf_counter()
                windows.append(now - mark)
                mark = now
        end = perf_counter()
        cpu_seconds = process_time() - cpu
        after = proc.io_counters()
        if len(rows) % WINDOW:
            windows.append(end - mark)
        pages = db.execute("PRAGMA page_count").fetchone()[0]
        page_size = db.execute("PRAGMA page_size").fetchone()[0]
        return {
            "cache_size": db.execute("PRAGMA cache_size").fetchone()[0],
            "wall_seconds": end - start,
            "cpu_seconds": cpu_seconds,
            "read_bytes": after.read_bytes - before.read_bytes,
            "write_bytes": after.write_bytes - before.write_bytes,
            "database_bytes": pages * page_size,
            "window_seconds": windows,
        }


def compare(rows: list[Keys], output: Path, repeat: int) -> dict[str, Any]:
    rounds = []
    for n in range(repeat):
        shift = n % len(MODES)
        results = {}
        for mode in MODES[shift:] + MODES[:shift]:
            results[mode] = measure(rows, mode, output)
            print(n + 1, mode, round(results[mode]["wall_seconds"], 4), flush=True)
        rounds.append(results)
    return {
        "window_rows": WINDOW,
        "rounds": rounds,
        "medians": {
            mode: {
                field: median(r[mode][field] for r in rounds)
                for field in (
                    "wall_seconds",
                    "cpu_seconds",
                    "read_bytes",
                    "write_bytes",
                    "database_bytes",
                )
            }
            for mode in MODES
        },
        "paired_seconds": {
            f"both_minus_{mode}": median(
                r["both"]["wall_seconds"] - r[mode]["wall_seconds"] for r in rounds
            )
            for mode in MODES
            if mode != "both"
        },
    }


def rebuild(
    source: Path, output: Path, reference: dict[str, Any], *, profile: bool
) -> None:
    """Compare a fresh standalone build to the published batch, ignoring its timestamp."""
    profiler = cProfile.Profile() if profile else None
    with TemporaryDirectory(dir=output) as work:
        root = Path(work)
        proc = psutil.Process()
        before = proc.io_counters()
        start = perf_counter()
        cpu = process_time()
        if profiler is None:
            batch = build_silver(source, root)
        else:
            batch = profiler.runcall(build_silver, source, root)
        elapsed = perf_counter() - start
        cpu_seconds = process_time() - cpu
        after = proc.io_counters()

        result = verify_silver(batch, source.stem)
        expected = reference.copy()
        for manifest in (result, expected):
            manifest.pop("created_at_utc")
        if result != expected:
            raise ValueError("Rebuilt Silver differs from the reference")
        if profiler:
            profiler.dump_stats(str(output / "silver.prof"))
        save(
            output / ("profile.json" if profile else "standalone.json"),
            {
                "wall_seconds": elapsed,
                "cpu_seconds": cpu_seconds,
                "read_bytes": after.read_bytes - before.read_bytes,
                "write_bytes": after.write_bytes - before.write_bytes,
                "manifest": result,
            },
        )


def benchmark(
    source: Path,
    output: Path,
    repeat: int,
    *,
    profile: bool = False,
    prepare_repeat: int = 1,
) -> None:
    if repeat < 1 or prepare_repeat < 1:
        raise ValueError("Expected at least one round")
    digest = verify_bronze(source)
    batch = source.parent.parent / "silver" / f"{digest}-v{CURRENT_SILVER_VERSION}"
    reference = verify_silver(batch, digest)
    output.mkdir(parents=True, exist_ok=False)
    if profile:
        rebuild(source, output, reference, profile=True)
        rebuild(source, output, reference, profile=False)
    samples = []
    rows: list[Keys] = []
    for _ in range(prepare_repeat):
        rows.clear()
        rows, timings = load_keys(source, batch)
        samples.append(timings)
    if verify_bronze(source) != digest or verify_silver(batch, digest) != reference:
        raise ValueError("Inputs changed during preparation")
    save(
        output / "preparation.json",
        {
            "source_sha256": digest,
            "rounds": samples,
            "median_seconds": {
                key: median(s[key] for s in samples) for key in samples[0]
            },
        },
    )
    result = compare(rows, output, repeat)
    save(
        output / "indexes.json",
        {
            "source_sha256": digest,
            "counts": reference["counts"],
            "python": platform.python_version(),
            "platform": platform.platform(),
            "sqlite": sqlite3.sqlite_version,
            **result,
        },
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source",
        type=Path,
        required=True,
        help="Verified Bronze .raw with sibling Silver layer",
    )
    parser.add_argument(
        "--output", type=Path, required=True, help="New directory for measurements"
    )
    parser.add_argument(
        "--repeat", type=int, default=4, help="Rotating rounds of the SQLite controls"
    )
    parser.add_argument(
        "--prepare-repeat",
        type=int,
        default=1,
        help="Passes timing per-row preparation",
    )
    parser.add_argument(
        "--profile",
        action="store_true",
        help="Compare fresh Silver builds with and without cProfile",
    )
    args = parser.parse_args()
    benchmark(
        args.source,
        args.output,
        args.repeat,
        profile=args.profile,
        prepare_repeat=args.prepare_repeat,
    )
