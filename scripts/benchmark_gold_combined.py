"""Compare SQLite, date coverage with SQLite and date coverage with exact compact lookup."""

import argparse
import multiprocessing
import platform
import sqlite3
import sys
import tempfile
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from statistics import median
from typing import Any

import psutil
import pyarrow as pa

from aeroflow.gold.dedup import SilverEvidence, check_coverage
from aeroflow.infrastructure.checksum import calculate_sha256
from scripts import benchmark_gold_dedup as dedup

MODES: tuple[dedup.Mode, ...] = ("sqlite", "coverage", "combined")


@dataclass(frozen=True)
class Trial:
    index: str
    peak_rss_bytes: int
    measurement: dedup.Measurement


def run_one(
    case: dedup.Fixture,
    folder: Path,
    mode: dedup.Mode,
    evidence: list[SilverEvidence],
) -> Trial:
    measurement = dedup.measure(case, folder, mode, evidence)
    if sys.platform == "win32":
        peak = psutil.Process().memory_info().peak_wset
    else:
        import resource

        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        if sys.platform != "darwin":
            peak *= 1024
    return Trial(dedup.index_for(mode, measurement.coverage), peak, measurement)


def compare(case: dedup.Fixture, folder: Path, repeat: int) -> dict[str, Any]:
    evidence = dedup.fixture_evidence(case, folder)
    silver_hashes = [calculate_sha256(s.path) for s in evidence]
    rounds: list[dict[str, Trial]] = []
    for i in range(repeat):
        shift = i % len(MODES)
        trials: dict[str, Trial] = {}
        for mode in MODES[shift:] + MODES[:shift]:
            # A fresh process gives each trial its own RSS high-water mark.
            with (
                tempfile.TemporaryDirectory(dir=folder) as work,
                ProcessPoolExecutor(
                    max_workers=1, mp_context=multiprocessing.get_context("spawn")
                ) as pool,
            ):
                trials[mode] = pool.submit(
                    run_one, case, Path(work), mode, evidence
                ).result()
        rounds.append(trials)

    for path, digest, source in zip(
        (case.left, case.right), (case.left_id, case.right_id), evidence, strict=True
    ):
        if (
            calculate_sha256(path) != digest
            or dedup.verified_evidence(source.path.parent, digest, case.size) != source
        ):
            raise ValueError("Fixture changed during measurement")
    if silver_hashes != [calculate_sha256(s.path) for s in evidence]:
        raise ValueError("Silver changed during measurement")
    decisions = {
        t[k].measurement.coverage for t in rounds for k in ("coverage", "combined")
    }
    if len(decisions) != 1 or None in decisions:
        raise ValueError("Inconsistent coverage decisions")

    summaries = {}
    for mode in MODES:
        runs = [t[mode] for t in rounds]
        summaries[mode] = {
            "index": runs[0].index,
            "wall_seconds": median(r.measurement.wall_seconds for r in runs),
            "peak_rss_bytes": median(r.peak_rss_bytes for r in runs),
            "temporary_bytes": median(r.measurement.temporary_bytes for r in runs),
        }
    return {
        "input_rows": case.size * 2,
        "source_sha256": [case.left_id, case.right_id],
        "shared_rows": case.copies,
        "medians": summaries,
        "paired_seconds_saved": {
            f"{a}_minus_{b}": median(
                t[a].measurement.wall_seconds - t[b].measurement.wall_seconds
                for t in rounds
            )
            for a, b in (
                ("sqlite", "coverage"),
                ("sqlite", "combined"),
                ("coverage", "combined"),
            )
        },
        "trials": [{key: asdict(value) for key, value in t.items()} for t in rounds],
    }


def benchmark(
    batch: Path, output: Path, rows: list[int], overlaps: list[int], repeat: int
) -> None:
    dedup.validate_scenarios(rows, overlaps, repeat)
    if output.exists():
        raise FileExistsError(output)
    paths, sources = dedup.verified_population(batch, coverage=True)
    output.mkdir(parents=True)
    dedup.save(
        output / "environment.json",
        {
            "batch": batch.name,
            "started_at": datetime.now(UTC).isoformat(),
            "platform": platform.platform(),
            "python": platform.python_version(),
            "pyarrow": pa.__version__,
            "sqlite": sqlite3.sqlite_version,
            "logical_cpus": psutil.cpu_count(),
            "ram_bytes": psutil.virtual_memory().total,
            "rows": rows,
            "overlap_percent": overlaps,
            "repeat": repeat,
            "batch_coverage": asdict(check_coverage(sources)),
        },
    )
    for n in rows:
        for percent in overlaps:
            with tempfile.TemporaryDirectory(dir=output) as work:
                case = dedup.make_fixture(Path(work), paths, n, percent)
                result = compare(case, Path(work), repeat)
            dedup.save(
                output / f"rows-{n}-overlap-{percent}.json",
                {"overlap_percent": percent, **result},
            )
            times = " ".join(
                f"{mode}={result['medians'][mode]['wall_seconds']:.4f}"
                for mode in MODES
            )
            print(f"{n:,} rows, {percent}% overlap, medians (s) {times}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--rows", type=int, nargs="+", default=[10_000, 100_000])
    parser.add_argument("--overlap", type=int, nargs="+", default=[0, 1, 10, 50, 100])
    parser.add_argument("--repeat", type=int, default=3)
    args = parser.parse_args()
    benchmark(args.batch, args.output, args.rows, args.overlap, args.repeat)
