"""Compare Silver prototypes against verified v7 artifacts without publishing changes."""

import argparse
import csv
import multiprocessing
import os
import platform
import sqlite3
from collections.abc import Callable
from concurrent.futures import ProcessPoolExecutor
from contextlib import closing, nullcontext
from itertools import batched, islice
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter, process_time
from typing import Any, NamedTuple

import psutil
import pyarrow as pa
import pyarrow.parquet as pq

from aeroflow.contract_versions import CURRENT_SILVER_VERSION
from aeroflow.infrastructure.checksum import calculate_sha256
from aeroflow.ingestion.bronze import verify_bronze
from aeroflow.ingestion.local import ingest_local
from aeroflow.validation.silver import build_silver, read_flight_header, verify_silver
from aeroflow.validation.silver_schema import QUARANTINE_SCHEMA, SILVER_SCHEMA
from scripts.benchmark_silver_indexes import SetIndex, SQLiteIndex, peak_rss
from scripts.benchmark_year import save
from scripts.silver_variants import transform


class Variant(NamedTuple):
    storage: str
    numeric: str = "default"
    encoder: bool = False


VARIANTS = {
    "default": Variant("default"),
    "cache128": Variant("cache128"),
    "sets": Variant("sets"),
    "numeric": Variant("sets", "numeric"),
    "encoder": Variant("sets", "default", True),
    "arrow": Variant("sets", "arrow"),
    "fast": Variant("sets", "numeric", True),
    "vector": Variant("sets", "arrow", True),
}
MODES = ("production", *VARIANTS)


class Source(NamedTuple):
    path: Path
    counts: dict[str, int]
    hashes: dict[str, str]


def reference(path: Path, root: Path, limit: int | None) -> Source:
    digest = verify_bronze(path)
    folder = path.parent.parent / "silver" / f"{digest}-v{CURRENT_SILVER_VERSION}"
    if limit is not None:
        sample = root / f"{digest}.csv"
        with (
            path.open(encoding="utf-8-sig", newline="") as stream,
            sample.open("x", encoding="utf-8", newline="") as out,
        ):
            csv.writer(out).writerows(
                islice(csv.reader(stream, strict=True), limit + 1)
            )
        path = ingest_local(sample, root / "bronze", "BTS benchmark prefix")
        folder = build_silver(path, root / "silver")
    manifest = verify_silver(folder, path.stem)
    if limit is not None and manifest["counts"]["input"] != limit:
        raise ValueError("Sample exceeds available rows")
    return Source(path, manifest["counts"], manifest["artifacts_sha256"])


type RowIndex = SQLiteIndex | SetIndex


def write_rows(
    source: Path,
    root: Path,
    digest: str,
    variant: Variant,
    select_index: Callable[[int, int], RowIndex],
    *,
    batch_size: int = 10_000,
    progress: Callable[[int, int], None] | None = None,
) -> dict[str, int]:
    """Shared experimental writer for isolated and integrated measurements."""
    counts = dict.fromkeys(
        (
            "input",
            "silver",
            "quarantine",
            "exact_duplicate_rows",
            "candidate_key_eligible",
            "candidate_key_repeated_rows",
        ),
        0,
    )
    with (
        source.open(encoding="utf-8-sig", newline="") as stream,
        pq.ParquetWriter(root / "silver.parquet", SILVER_SCHEMA) as accepted,
        pq.ParquetWriter(root / "quarantine.parquet", QUARANTINE_SCHEMA) as rejected,
    ):
        reader = csv.reader(stream, strict=True)
        header = read_flight_header(reader)
        for block in batched(reader, batch_size):
            index = select_index(counts["input"], len(block))
            good: list[dict[str, Any]] = []
            bad: list[dict[str, Any]] = []
            for row_hash, key, record in transform(
                header,
                block,
                counts["input"] + 1,
                digest,
                numeric=variant.numeric,
                encoder=variant.encoder,
            ):
                duplicate, repeated = index.check(row_hash, key)
                record.update(
                    is_exact_duplicate=duplicate,
                    candidate_flight_key=key,
                    is_candidate_key_repeated=repeated,
                )
                (bad if "reasons" in record else good).append(record)
                counts["exact_duplicate_rows"] += duplicate
                counts["candidate_key_eligible"] += key is not None
                counts["candidate_key_repeated_rows"] += bool(repeated)
            counts["input"] += len(block)
            counts["silver"] += len(good)
            counts["quarantine"] += len(bad)
            if good:
                accepted.write_table(pa.Table.from_pylist(good, schema=SILVER_SCHEMA))
            if bad:
                rejected.write_table(
                    pa.Table.from_pylist(bad, schema=QUARANTINE_SCHEMA)
                )
            if progress is not None:
                progress(counts["input"], counts["quarantine"])
    return counts


def prototype(source: Source, root: Path, variant: Variant) -> None:
    digest = verify_bronze(source.path)
    with (
        nullcontext(None)
        if variant.storage == "sets"
        else closing(sqlite3.connect(root / "duplicates.sqlite3"))
    ) as db:
        index = SetIndex() if db is None else SQLiteIndex(db, variant.storage)
        counts = write_rows(source.path, root, digest, variant, lambda *_: index)
    if verify_bronze(source.path) != digest or counts != source.counts:
        raise ValueError("Silver input or counts differ")
    hashes = {
        name: calculate_sha256(root / name)
        for name in ("silver.parquet", "quarantine.parquet")
    }
    if hashes != source.hashes:
        raise ValueError("Silver Parquet hashes differ")


def run_one(source: Source, mode: str, folder: Path) -> dict[str, Any]:
    proc = psutil.Process()
    with TemporaryDirectory(dir=folder) as scratch:
        root = Path(scratch)
        before = proc.io_counters()
        cpu = process_time()
        start = perf_counter()
        if mode == "production":
            batch = build_silver(source.path, root)
            result = verify_silver(batch, source.path.stem)
            if (
                result["counts"] != source.counts
                or result["artifacts_sha256"] != source.hashes
            ):
                raise ValueError("Production differs from reference")
        else:
            prototype(source, root, VARIANTS[mode])
        elapsed = perf_counter() - start
        consumed = process_time() - cpu
        after = proc.io_counters()
        return {
            "pid": os.getpid(),
            "wall_seconds": elapsed,
            "cpu_seconds": consumed,
            "peak_rss_bytes": peak_rss(),
            "read_bytes": after.read_bytes - before.read_bytes,
            "write_bytes": after.write_bytes - before.write_bytes,
        }


def run_group(
    sources: list[Source], mode: str, workers: int, folder: Path
) -> dict[str, Any]:
    start = perf_counter()
    with ProcessPoolExecutor(
        workers, mp_context=multiprocessing.get_context("spawn")
    ) as pool:
        futures = [pool.submit(run_one, s, mode, folder) for s in sources]
        runs = [f.result() for f in futures]
    elapsed = perf_counter() - start
    peaks = {r["pid"]: r["peak_rss_bytes"] for r in runs}
    return {
        "mode": mode,
        "workers": workers,
        "wall_seconds": elapsed,
        "sum_worker_peaks": sum(peaks.values()),
        **{
            k: sum(r[k] for r in runs)
            for k in ("cpu_seconds", "read_bytes", "write_bytes")
        },
        "runs": runs,
    }


def benchmark(
    paths: list[Path],
    output: Path,
    modes: list[str],
    workers: list[int],
    repeat: int,
    rows: int | None = None,
) -> None:
    if (
        not paths
        or not modes
        or not workers
        or repeat < 1
        or (rows is not None and rows < 1)
    ):
        raise ValueError("Expected positive rounds, sources and scenarios")
    if len({p.stem for p in paths}) != len(paths):
        raise ValueError("Expected distinct sources")
    cases = [(mode, w) for mode in modes for w in workers]
    if len(set(cases)) != len(cases) or any(
        m not in MODES or w < 1 or w > len(paths) for m, w in cases
    ):
        raise ValueError("Invalid scenario or worker count")
    output.mkdir(parents=True, exist_ok=False)
    rounds = []
    with TemporaryDirectory(dir=output) as work:
        root = Path(work)
        sources = [reference(p, root, rows) for p in paths]
        for i in range(repeat):
            shift = i % len(cases)
            current = {}
            for mode, w in cases[shift:] + cases[:shift]:
                label = f"{mode}-{w}"
                result = run_group(sources, mode, w, root)
                current[label] = result
                print(i + 1, label, round(result["wall_seconds"], 3), flush=True)
            rounds.append(current)
            save(output / f"round-{i + 1}.json", current)
    save(
        output / "summary.json",
        {
            "python": platform.python_version(),
            "pyarrow": pa.__version__,
            "sqlite": sqlite3.sqlite_version,
            "prefix_rows": rows,
            "sources": [
                {
                    "original_sha256": p.stem,
                    "sha256": s.path.stem,
                    "counts": s.counts,
                    "hashes": s.hashes,
                }
                for p, s in zip(paths, sources, strict=True)
            ],
            "medians": {
                label: {
                    k: median(r[label][k] for r in rounds)
                    for k in (
                        "wall_seconds",
                        "cpu_seconds",
                        "read_bytes",
                        "write_bytes",
                        "sum_worker_peaks",
                    )
                }
                for label in rounds[0]
            },
        },
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sources", nargs="+", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--modes", nargs="+", choices=MODES, required=True)
    parser.add_argument("--workers", nargs="+", type=int, default=[1])
    parser.add_argument(
        "--rows", type=int, help="First N CSV records per file, defaults to all"
    )
    parser.add_argument("--repeat", type=int, default=3)
    args = parser.parse_args()
    benchmark(
        args.sources, args.output, args.modes, args.workers, args.repeat, args.rows
    )
