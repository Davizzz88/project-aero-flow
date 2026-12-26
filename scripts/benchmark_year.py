"""Run a fresh BTS calendar year, replay it, audit the batch and time queries."""

import argparse
import json
import platform
import sys
from calendar import monthrange
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from datetime import UTC, date, datetime
from importlib.metadata import version
from pathlib import Path
from statistics import median
from threading import Event, get_ident
from time import perf_counter, process_time
from typing import Any

import psutil

from aeroflow.gold.audit import audit_months
from aeroflow.gold.prepare import verify_gold
from aeroflow.gold.session import GoldSession
from aeroflow.infrastructure.catalog import Catalog
from aeroflow.infrastructure.observability import Field, execution, listen
from aeroflow.pipeline import PipelineInput, run_pipeline_many

STEM = "On_Time_Reporting_Carrier_On_Time_Performance_"
SAMPLE_SECONDS = 0.25
GROUPINGS = ((), ("month",), ("airline",), ("origin_id", "destination_id"))


def inputs_for_year(directory: Path, year: int) -> list[PipelineInput]:
    sources = []
    for month in range(1, 13):
        suffix = f"_{year}_{month}"
        path = directory / f"{STEM}(1987_present){suffix}.csv"
        if not path.is_file():
            raise FileNotFoundError(path)
        url = f"https://transtats.bts.gov/PREZIP/{STEM}1987_present{suffix}.zip"
        sources.append(PipelineInput(path, f"{url} | {path.name}"))
    return sources


def save(path: Path, data: object) -> None:
    with path.open("x", encoding="utf-8") as stream:
        json.dump(data, stream, default=str, indent=2, allow_nan=False)
        stream.write("\n")


def sample(root: Path, worker: int, stop: Event) -> dict[str, Any]:
    """Sample the process and nearest project frame. Never capture arguments."""
    stats: dict[str, Any] = {"samples": 0, "peak_rss_bytes": 0}
    process = psutil.Process()
    locations: Counter[str] = Counter()
    while not stop.is_set():
        frame = sys._current_frames().get(worker)
        while frame:
            module = frame.f_globals.get("__name__", "")
            if module.startswith("aeroflow."):
                locations[f"{module}:{frame.f_code.co_name}:{frame.f_lineno}"] += 1
                break
            frame = frame.f_back
        del frame
        stats["samples"] += 1
        stats["peak_rss_bytes"] = max(
            stats["peak_rss_bytes"], process.memory_info().rss
        )
        for layer in ("silver", "gold"):
            for file in (root / layer).glob(".*-stage-*/*.sqlite3"):
                try:
                    size = file.stat().st_size
                except FileNotFoundError:
                    continue
                key = f"{layer}_peak_temp_db_bytes"
                stats[key] = max(stats.get(key, 0), size)
        stop.wait(SAMPLE_SECONDS)
    stats["frames"] = dict(locations.most_common())
    return stats


def run_once(sources: list[PipelineInput], root: Path, label: str) -> Path:
    stop = Event()
    process = psutil.Process()
    with execution(root=True) as key, ThreadPoolExecutor(max_workers=1) as pool:
        print(label, key, flush=True)
        observer = pool.submit(sample, root, get_ident(), stop)
        try:
            before = process.io_counters()
            start_cpu = process_time()
            start = perf_counter()
            result = run_pipeline_many(sources, root)
            elapsed = perf_counter() - start
            cpu = process_time() - start_cpu
            after = process.io_counters()
        finally:
            stop.set()
        stats = observer.result()
    detail = Catalog(root).operations.detail(key)
    if not detail or detail["batch_id"] != result.batch_id:
        raise RuntimeError("Execution and published batch do not match")
    stats.update(
        wall_seconds=elapsed,
        cpu_seconds=cpu,
        read_bytes=after.read_bytes - before.read_bytes,
        write_bytes=after.write_bytes - before.write_bytes,
        execution=detail,
    )
    save(root / f"{label}.json", stats)
    print(label, round(elapsed, 3), result.batch_id, flush=True)
    return result.gold


def queries(batch: Path, repeat: int) -> dict[str, Any]:
    start = perf_counter()
    with GoldSession(batch) as session:
        results: dict[str, Any] = {"open_seconds": perf_counter() - start}
        for dims in GROUPINGS:
            times = []
            for _ in range(repeat):
                start = perf_counter()
                rows = session.summarize(dims)
                times.append(perf_counter() - start)
            results[",".join(dims) or "overall"] = {
                "groups": len(rows),
                "seconds": times,
                "median_seconds": median(times),
            }
    return results


def benchmark(directory: Path, root: Path, year: int, repeat: int) -> None:
    months = [date(year, m, 1) for m in range(1, 13)]
    sources = inputs_for_year(directory, year)
    lookup = directory / "airport-lookup"
    if not lookup.is_file():
        raise FileNotFoundError(lookup)
    if repeat < 1:
        raise ValueError("Expected at least one query per grouping")
    root.mkdir(parents=True, exist_ok=False)
    save(
        root / "environment.json",
        {
            "started_at": datetime.now(UTC),
            "year": year,
            "repeat": repeat,
            "platform": platform.platform(),
            "python": platform.python_version(),
            "packages": {
                p: version(p) for p in ("psutil", "duckdb", "pyarrow", "pandas")
            },
            "logical_cpus": psutil.cpu_count(),
            "physical_cpus": psutil.cpu_count(logical=False),
            "ram_bytes": psutil.virtual_memory().total,
            "sample_seconds": SAMPLE_SECONDS,
        },
    )
    decisions: list[dict[str, Field]] = []

    def capture(name: str, fields: dict[str, Field]) -> None:
        if name == "gold.deduplication":
            decisions.append(fields)

    with listen(capture):
        gold = run_once(sources, root, "fresh")
        if len(decisions) != 1:
            raise RuntimeError("Expected exactly one Gold deduplication decision")
        if run_once(sources, root, "replay") != gold or len(decisions) != 1:
            raise RuntimeError("Replay did not reuse the original Gold batch")
    decision = decisions[0]
    manifest = verify_gold(gold)
    save(
        root / "strategy.json",
        {
            "batch_id": manifest["batch_id"],
            "counts": manifest["counts"],
            "coverage": {
                key: decision[key]
                for key in ("decision", "distinct_dates", "overlapping_pairs")
            },
            **{
                key: decision[key]
                for key in (
                    "index",
                    "coverage_seconds",
                    "payload_bytes",
                    "comparisons",
                    "payload_read_bytes",
                )
            },
        },
    )
    start = perf_counter()
    audit = audit_months(gold, months, lookup)
    save(root / "audit.json", {"wall_seconds": perf_counter() - start, **asdict(audit)})
    if any(
        check.days_observed != monthrange(year, check.month.month)[1]
        for check in audit.checks
    ):
        raise ValueError("Incomplete calendar coverage, see audit.json")
    save(root / "queries.json", queries(gold, repeat))
    print(audit.quality["total"], flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--repeat", type=int, default=5)
    args = parser.parse_args()
    benchmark(args.inputs, args.output, args.year, args.repeat)
