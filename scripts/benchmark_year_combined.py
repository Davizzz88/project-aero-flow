"""Run strategy C in a dedicated benchmark process without changing the Gold writer."""

import argparse
import sqlite3
from collections.abc import Iterator
from contextlib import ExitStack, closing, contextmanager
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import Any, cast
from unittest.mock import patch

from aeroflow.contract_versions import GoldContract
from aeroflow.gold import prepare
from scripts import benchmark_gold_dedup as dedup
from scripts import benchmark_year


@contextmanager
def combined_gold(gold_root: Path) -> Iterator[list[dict[str, Any]]]:
    """Intercept only fresh builds under this experiment's private output root."""
    original = prepare._prepare
    decisions: list[dict[str, Any]] = []

    def build(
        sources: list[tuple[str, prepare.Source, dict[str, Any]]],
        identity: dict[str, Any],
        batch_id: str,
        destination: Path,
        stage: Path,
        contract: GoldContract,
    ) -> dict[str, int]:
        if destination.parent.resolve() != gold_root.resolve():
            raise ValueError("Unexpected Gold output during the experiment")
        start = perf_counter()
        # prepare_gold has already verified the manifests and consolidated selections.
        evidence = [
            dedup.SilverEvidence(
                source.silver / "silver.parquet",
                digest,
                manifest["counts"]["silver"],
                manifest["counts"]["exact_duplicate_rows"],
            )
            for digest, source, manifest in sources
        ]
        coverage = dedup.check_coverage(evidence)
        index = dedup.index_for("combined", coverage)
        stats: dict[str, Any] = {
            "batch_id": batch_id,
            "coverage": asdict(coverage),
            "index": index,
            "coverage_seconds": perf_counter() - start,
        }
        print("Gold", stats, flush=True)
        with ExitStack() as stack:
            compact = None
            if index == "compact":
                work = Path(stack.enter_context(TemporaryDirectory(dir=gold_root)))
                db = stack.enter_context(
                    closing(sqlite3.connect(work / "compact.sqlite3"))
                )
                payload = stack.enter_context((work / "rows.bin").open("x+b"))
                compact = dedup.CompactIndex(db, payload)
            connection = cast(sqlite3.Connection | None, compact)

            def lookup(
                seen: sqlite3.Connection,
                record: dict[str, Any],
                values: list[str],
                indices: list[int],
            ) -> dict[str, Any]:
                return dedup.lineage_record(connection, record, values, indices)

            # The original writer still creates and removes its empty SQLite schema.
            with patch.object(prepare, "_lineage_record", lookup):
                counts: dict[str, int] = original(
                    sources, identity, batch_id, destination, stage, contract
                )
            stats.update(
                counts=counts,
                payload_bytes=compact.end if compact else 0,
                comparisons=compact.comparisons if compact else 0,
                payload_read_bytes=compact.read_bytes if compact else 0,
            )
        decisions.append(stats)
        return counts

    with patch.object(prepare, "_prepare", build):
        yield decisions


def benchmark(directory: Path, root: Path, year: int, repeat: int) -> None:
    with combined_gold(root / "gold") as decisions:
        benchmark_year.benchmark(directory, root, year, repeat)
    if len(decisions) != 1:
        raise RuntimeError("Expected one fresh Gold build and one replay")
    benchmark_year.save(root / "strategy.json", decisions[0])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--year", type=int, required=True)
    parser.add_argument("--repeat", type=int, default=5)
    args = parser.parse_args()
    benchmark(args.inputs, args.output, args.year, args.repeat)
