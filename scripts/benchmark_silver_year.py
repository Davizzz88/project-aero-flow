"""Collect per-source metrics from the production Silver writer."""

import argparse
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import asdict
from pathlib import Path
from unittest.mock import patch

from aeroflow.contract_versions import CURRENT_SILVER_VERSION
from aeroflow.validation import silver
from aeroflow.validation.silver_index import BatchIndex, Limits
from scripts.benchmark_year import benchmark, save

__all__ = ["Limits", "experiment", "run"]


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
        index = BatchIndex(stage, limits)
        counts = original(source, destination, digest, stage, batch_size, index=index)
        reports.append(
            {
                "source_sha256": digest,
                "counts": counts,
                "spill_reason": index.spill_reason,
                "spill_rows": index.spill_rows,
                "spill_seconds": index.spill_seconds,
                "spill_bytes": index.spill_bytes,
                "sampled_rss_bytes": max(
                    index.peak_rss, index.process.memory_info().rss
                ),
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
