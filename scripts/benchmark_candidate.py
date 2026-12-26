"""Exercise the sequential Silver and analytical candidate in a private data root."""

import argparse
import json
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager, redirect_stdout
from io import StringIO
from pathlib import Path
from typing import Any
from unittest.mock import patch

import duckdb

from aeroflow.contract_versions import CURRENT_GOLD_VERSION
from aeroflow.gold import audit, lineage, quality, query, session
from scripts import benchmark_silver_year as silver
from scripts import benchmark_year
from scripts.benchmark_memory import measure
from scripts.benchmark_query_options import configure
from scripts.benchmark_year import save
from scripts.compare_gold_years import read
from scripts.compare_silver_years import compare_years


@contextmanager
def analytical_candidate(root: Path) -> Iterator[list[bool]]:
    """Patch only the benchmark process. Leave the reference batch untouched."""
    target = (root / "gold").resolve()
    decisions: list[bool] = []

    def connect(batch: Path) -> duckdb.DuckDBPyConnection:
        db = lineage.connect_lineage(batch)
        try:
            if batch.resolve().parent == target:
                decisions.append(configure(db, "unique"))
            return db
        except BaseException:
            db.close()
            raise

    with ExitStack() as stack:
        for module in (session, query, audit, quality):
            stack.enter_context(patch.object(module, "connect_lineage", connect))
        yield decisions


def run(inputs: Path, root: Path, year: int, repeat: int) -> None:
    queries = benchmark_year.queries

    def measured(batch: Path, count: int) -> dict[str, Any]:
        with measure() as stats:
            results = queries(batch, count)
        save(root / "query-memory.json", stats)
        return results

    with (
        analytical_candidate(root) as decisions,
        patch.object(benchmark_year, "queries", measured),
    ):
        silver.run(inputs, root, year, repeat, silver.Limits())
    if len(decisions) != 2:
        raise ValueError("Expected an audit connection and a query session")
    save(
        root / "candidate.json",
        {"audit_unique": decisions[0], "session_unique": decisions[1]},
    )


def verify_interfaces(batch: Path, months: list[dict[str, Any]]) -> None:
    from fastapi.testclient import TestClient

    from aeroflow.api import create_app
    from aeroflow.cli import main

    output = StringIO()
    with redirect_stdout(output):
        status = main(["report", "--batch", str(batch), "--group-by", "month"])
    if status or json.loads(output.getvalue()) != months:
        raise ValueError("CLI and monthly audit differ")
    with TestClient(create_app([batch])) as client:
        response = client.get(
            "/api/v1/delays", params={"group_by": "month", "limit": 12}
        )
        response.raise_for_status()
        data = response.json()
    if data["batch_id"] != batch.name[:64] or data["items"] != months:
        raise ValueError("API and monthly audit differ")


def verify(reference: Path, root: Path) -> None:
    with analytical_candidate(root) as decisions:
        report = compare_years(reference, root)
        batch = root / "gold" / f"{report['batch_id']}-v{CURRENT_GOLD_VERSION}"
        verify_interfaces(batch, read(root, "audit")["months"])
    if len(decisions) != 3:
        raise ValueError("Expected candidate Python, CLI and API connections")
    report["interfaces"] = dict(zip(("python", "cli", "api"), decisions, strict=True))
    save(root / "comparison.json", report)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inputs", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--reference", type=Path, required=True)
    parser.add_argument("--year", type=int, default=2025)
    parser.add_argument("--repeat", type=int, default=5)
    args = parser.parse_args()
    run(args.inputs, args.output, args.year, args.repeat)
    verify(args.reference, args.output)
