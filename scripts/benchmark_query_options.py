"""One isolated pass over the four annual queries and three DuckDB alternatives."""

import argparse
import hashlib
import json
import multiprocessing
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from typing import Any
from unittest.mock import patch

import duckdb

from aeroflow.gold import lineage, session
from scripts.benchmark_memory import measure
from scripts.benchmark_year import GROUPINGS, save

OPTIONS = ("reference", "threads", "memory", "unique")


def configure(connection: duckdb.DuckDBPyConnection, option: str) -> bool:
    """Return True only when every SQL partition, including NULL, is a singleton."""
    if option == "threads":
        connection.execute("SET threads = 2")
    elif option == "memory":
        connection.execute("SET memory_limit = '1GB'")
    elif option == "unique":
        return lineage.use_unique_positions(connection)
    elif option != "reference":
        raise ValueError("Unknown query option")
    return False


def timings(nodes: list[dict[str, Any]]) -> Counter[str]:
    result: Counter[str] = Counter()
    for node in nodes:
        result[node["type"]] += round(node["timing"] * 1_000_000)
        result.update(timings(node.get("children", [])))
    return result


def trial(batch: Path, dims: tuple[str, ...], option: str) -> dict[str, Any]:
    with TemporaryDirectory() as scratch, measure() as memory:
        profile = Path(scratch) / "profile.json"
        # Each trial must start with the original ordered view.
        connect = partial(lineage.connect_lineage, check_unique=False)
        with (
            patch.object(session, "connect_lineage", connect),
            session.GoldSession(batch) as gold,
        ):
            db = gold._open_connection()
            start = perf_counter()
            shortcut = configure(db, option)
            setup = perf_counter() - start
            db.execute("SET enable_profiling='json'")
            db.execute("SET profiling_output = ?", [str(profile)])
            with measure() as query:
                rows = gold.summarize(dims)
            db.execute("PRAGMA disable_profiling")
        plan = json.loads(profile.read_text(encoding="utf8"))
    payload = json.dumps(rows, sort_keys=True, default=str, allow_nan=False)
    return {
        "groups": len(rows),
        "sha256": hashlib.sha256(payload.encode()).hexdigest(),
        "shortcut": shortcut,
        "setup_seconds": setup,
        "query": query,
        "session": memory,
        "system": plan["system"],
        "operator_microseconds": timings(plan["operator"]),
    }


def run(batch: Path, output: Path) -> None:
    output.mkdir(parents=True, exist_ok=False)
    for i, dims in enumerate(GROUPINGS):
        name = ",".join(dims) or "overall"
        reports = {}
        for option in OPTIONS[i:] + OPTIONS[:i]:
            with ProcessPoolExecutor(
                1, mp_context=multiprocessing.get_context("spawn")
            ) as pool:
                try:
                    report = pool.submit(trial, batch, dims, option).result()
                except duckdb.OutOfMemoryException:
                    if option != "memory":
                        raise
                    reports[option] = {"error": "out of memory"}
                    continue
            reports[option] = report
            print(
                name,
                option,
                round(report["session"]["wall_seconds"], 2),
                round(report["session"]["peak_bytes"] / 2**20),
                flush=True,
            )
        save(output / f"{name}.json", reports)
        if any(
            r["sha256"] != reports["reference"]["sha256"]
            for r in reports.values()
            if "error" not in r
        ):
            raise ValueError("Different query results")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    run(args.batch, args.output)
