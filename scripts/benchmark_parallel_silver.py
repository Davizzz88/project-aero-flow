"""Isolated Silver workers with ordered publication by the catalog owner."""

import argparse
import multiprocessing
import os
from collections.abc import Iterator, Sequence
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter, process_time
from typing import Any
from unittest.mock import patch

from aeroflow import pipeline
from aeroflow.contract_versions import CURRENT_SILVER_VERSION
from aeroflow.gold.prepare import Source, prepare_gold
from aeroflow.infrastructure.catalog import Catalog
from aeroflow.infrastructure.locking import file_lock
from aeroflow.infrastructure.observability import bind, event, operation
from aeroflow.infrastructure.operations import checkpoint
from aeroflow.infrastructure.runs import publish_directory
from aeroflow.ingestion.bronze import verify_bronze
from aeroflow.validation import silver
from scripts import benchmark_year
from scripts.benchmark_memory import INTERVAL, measure
from scripts.benchmark_silver_indexes import peak_rss
from scripts.benchmark_silver_variants import reference
from scripts.benchmark_silver_year import Limits, experiment
from scripts.benchmark_year import save
from scripts.compare_gold_years import read

BUDGET_MIB = 2048
PARENT_MIB = 256
WORKER_MIB = 512


def build_private(source: Path, root: Path, limits: Limits) -> dict[str, Any]:
    """Workers own only a digest-specific journal, lock and recovery area."""
    start = perf_counter()
    cpu = process_time()
    with experiment(root, limits) as builds:
        batch = silver.build_silver(source, root / "silver")
    if builds:
        report = builds[0]
    else:
        # An interrupted coordinator may have left a complete, verified output.
        report = {
            "source_sha256": source.stem,
            "counts": silver.verify_silver(batch, source.stem)["counts"],
            "spill_reason": "unknown",
        }
    return {
        **report,
        "worker_reused": not builds,
        "pid": os.getpid(),
        "peak_rss_bytes": peak_rss(),
        "cpu_seconds": process_time() - cpu,
        "wall_seconds": perf_counter() - start,
    }


def parallel_silver(
    files: Sequence[Path],
    root: Path,
    workers: int,
    limits: Limits,
    builds: list[dict[str, Any]],
) -> list[Source]:
    """Only the parent can register runs and publish into the shared directory."""
    shared = (root / "silver").resolve()
    private = root / ".silver-workers"
    version = f"-v{CURRENT_SILVER_VERSION}"
    pending = {p.stem: p for p in files if not (shared / f"{p.stem}{version}").exists()}

    def publish_in_order() -> list[Source]:
        pairs = []
        for position, p in enumerate(files, 1):
            event("source.selected", file_id=p.stem, position=position)
            pairs.append(Source(p, silver.build_silver(p, shared)))
        return pairs

    if not pending:
        return publish_in_order()
    original = silver._build_batch
    with ProcessPoolExecutor(
        workers, mp_context=multiprocessing.get_context("spawn")
    ) as pool:
        jobs = {
            key: pool.submit(build_private, p, private / key, limits)
            for key, p in pending.items()
        }

        def adopt(
            source: Path, destination: Path, digest: str, stage: Path, batch_size: int
        ) -> dict[str, int]:
            if destination.parent.resolve() != shared:
                return original(source, destination, digest, stage, batch_size)
            report = jobs[digest].result()
            prepared = private / digest / "silver" / destination.name
            manifest = silver.verify_silver(prepared, digest)
            counts: dict[str, int] = manifest["counts"]
            if (
                report["source_sha256"] != digest
                or counts != report["counts"]
                or verify_bronze(source) != digest
            ):
                raise ValueError("Worker result does not match verified source")
            checkpoint(counts["input"], counts["quarantine"])
            publish_directory(prepared, destination)
            builds.append(report)
            return counts

        with patch.object(silver, "_build_batch", adopt):
            return publish_in_order()


def run_pipeline(
    sources: Sequence[pipeline.PipelineInput],
    root: Path,
    workers: int,
    limits: Limits,
    builds: list[dict[str, Any]],
    phases: dict[str, Any],
) -> pipeline.BatchResult:
    """Use the normal catalog transaction and group the three phases explicitly."""

    @operation("pipeline")
    def grouped(files: Iterator[Path], data_root: Path) -> pipeline.BatchResult:
        with measure() as phases["bronze"]:
            paths = list(files)
        with measure(children=True) as phases["silver"]:
            pairs = parallel_silver(paths, data_root, workers, limits, builds)
        with measure() as phases["gold"]:
            gold = prepare_gold(pairs, data_root / "gold")
        result = pipeline.BatchResult(tuple(pairs), gold)
        bind(batch_id=result.batch_id, sources=len(pairs))
        return result

    root.mkdir(parents=True, exist_ok=True)
    with (
        file_lock(root / ".parallel-coordinator.lock"),
        patch.object(pipeline, "process_bronze", grouped),
    ):
        return pipeline.run_pipeline_many(sources, root)


def annual(
    inputs: Path, root: Path, year: int, workers: int, repeat: int, limits: Limits
) -> None:
    if not 1 <= workers <= 4:
        raise ValueError("Expected one to four workers")
    builds: list[dict[str, Any]] = []
    phases: dict[str, Any] = {}

    def runner(
        sources: Sequence[pipeline.PipelineInput], target: Path
    ) -> pipeline.BatchResult:
        label = "replay" if phases else "fresh"
        phases[label] = {}
        result = run_pipeline(sources, target, workers, limits, builds, phases[label])
        if len(builds) != 12 or any(b["worker_reused"] for b in builds):
            raise ValueError("Expected twelve independent builds and complete replay")
        save(target / f"memory-{label}.json", phases[label])
        return result

    with patch.object(benchmark_year, "run_pipeline_many", runner):
        benchmark_year.benchmark(inputs, root, year, repeat)
    save(
        root / "silver-experiment.json",
        {
            "variant": "fast",
            "alternatives": [5, 6, 7],
            "workers": workers,
            "interval_seconds": INTERVAL,
            "limits": asdict(limits),
            "builds": builds,
        },
    )


def select_workers(
    timings: dict[int, float], peaks: dict[int, float]
) -> tuple[list[int], int]:
    """Reserve room for full months even if the calibration samples are small."""
    eligible = sorted(
        w
        for w in timings
        if max(peaks[w] / 2**20, PARENT_MIB + w * WORKER_MIB) <= BUDGET_MIB
    )
    if not eligible:
        raise ValueError("No worker configuration meets the planning budget")
    best = min(timings[w] for w in eligible)
    return eligible, min(w for w in eligible if timings[w] <= best * 1.05)


def sweep(
    reference_root: Path, output: Path, rows: int, repeat: int, limits: Limits
) -> None:
    if rows < 1 or repeat < 1:
        raise ValueError("Expected positive sample and repeat counts")
    output.mkdir(parents=True, exist_ok=False)
    stages = read(reference_root, "fresh")["execution"]["stages"]
    rounds = []
    with TemporaryDirectory(dir=output) as work:
        root = Path(work)
        refs = [
            reference(reference_root / "bronze" / (s["file_id"] + ".raw"), root, rows)
            for s in stages
            if s["stage"] == "silver"
        ]
        if len({r.path.stem for r in refs}) != 12:
            raise ValueError("Expected twelve distinct samples")
        for i in range(repeat):
            order = [1, 2, 3, 4]
            offset = i % len(order)
            trial = {}
            for workers in order[offset:] + order[:offset]:
                builds: list[dict[str, Any]] = []
                with TemporaryDirectory(dir=root) as name:
                    folder = Path(name)
                    catalog = Catalog(folder)
                    with (
                        catalog.operations.track("silver", len(refs)),
                        measure(children=True) as stats,
                    ):
                        pairs = parallel_silver(
                            [r.path for r in refs], folder, workers, limits, builds
                        )
                    for pair, ref in zip(pairs, refs, strict=True):
                        manifest = silver.verify_silver(pair.silver, ref.path.stem)
                        if (
                            manifest["counts"] != ref.counts
                            or manifest["artifacts_sha256"] != ref.hashes
                        ):
                            raise ValueError("Sample output differs from Silver v7")
                if (
                    len(builds) != len(refs)
                    or len({b["pid"] for b in builds}) != workers
                ):
                    raise ValueError("Worker coverage incomplete")
                trial[workers] = {
                    **stats,
                    "worker_cpu_seconds": sum(b["cpu_seconds"] for b in builds),
                    "spills": sum(b["spill_reason"] != "none" for b in builds),
                }
                print(
                    i + 1,
                    workers,
                    round(stats["wall_seconds"], 2),
                    round(stats["peak_bytes"] / 2**20, 2),
                    flush=True,
                )
            rounds.append(trial)
            save(output / f"round-{i + 1}.json", trial)
    timings = {w: median(r[w]["wall_seconds"] for r in rounds) for w in order}
    peaks = {w: max(r[w]["peak_bytes"] for r in rounds) for w in order}
    eligible, chosen = select_workers(timings, peaks)
    save(
        output / "summary.json",
        {
            "rows_per_source": rows,
            "rounds": repeat,
            "limits": asdict(limits),
            "budget_mib": BUDGET_MIB,
            "parent_mib": PARENT_MIB,
            "worker_mib": WORKER_MIB,
            "median_seconds": timings,
            "peak_bytes": peaks,
            "eligible": eligible,
            "selected": chosen,
        },
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    compare = commands.add_parser("sweep")
    compare.add_argument("--reference", type=Path, required=True)
    compare.add_argument("--rows", type=int, default=50000)
    compare.add_argument("--repeat", type=int, default=4)
    year = commands.add_parser("annual")
    year.add_argument("--inputs", type=Path, required=True)
    year.add_argument("--year", type=int, default=2025)
    year.add_argument("--workers", type=int, required=True)
    year.add_argument("--repeat", type=int, default=5)
    for command in (compare, year):
        command.add_argument("--output", type=Path, required=True)
        command.add_argument("--rss-mib", type=int, default=448)
    args = parser.parse_args()
    limits = Limits(rss_mib=args.rss_mib)
    if args.command == "sweep":
        sweep(args.reference, args.output, args.rows, args.repeat, limits)
    else:
        annual(args.inputs, args.output, args.year, args.workers, args.repeat, limits)
