"""Compare Gold's SQLite deduplication with the same row preparation without SQL."""

import argparse
import csv
import json
import platform
import sqlite3
import tempfile
from collections.abc import Iterator, Mapping
from contextlib import ExitStack, closing, contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from itertools import count, zip_longest
from pathlib import Path
from statistics import median
from time import perf_counter, process_time
from typing import cast

import psutil

from aeroflow.gold.prepare import _lineage_record, verify_gold
from aeroflow.infrastructure.catalog import DIGEST
from aeroflow.infrastructure.checksum import calculate_sha256
from aeroflow.ingestion.bronze import verify_bronze
from aeroflow.validation.silver import read_flight_header

# Mirror _prepare's private, temporary schema. Keep the normal SQLite defaults.
SCHEMA = "CREATE TABLE seen (hash BLOB, raw TEXT, source TEXT, row INTEGER, PRIMARY KEY(hash, raw))"
type Rows = Iterator[list[str]]


class NoIndex:
    """Let _lineage_record do all its normal preparation and report every row as new."""

    rowcount = 1

    def execute(self, sql: str, parameters: tuple[object, ...]) -> NoIndex:
        if not sql.startswith("INSERT OR IGNORE INTO seen "):
            raise ValueError("Unexpected SQL in the no-index control")
        return self


def verified_inputs(batch: Path) -> list[Path]:
    """Only use a population already known to be distinct and entirely accepted."""
    manifest = verify_gold(batch, batch.name.partition("-")[0])
    if manifest["counts"]["input"] != manifest["counts"]["retained"]:
        raise ValueError("Use a batch without quarantine or excluded duplicates")
    sources = sorted(manifest["source_counts"])
    if len(sources) < 2:
        raise ValueError("Expected at least two distinct Bronze files")
    if not all(DIGEST.fullmatch(digest) for digest in sources):
        raise ValueError("Invalid source digest")
    paths = [batch.parent.parent / "bronze" / f"{digest}.raw" for digest in sources]
    for path in paths:
        verify_bronze(path)
    return paths


def synthetic(side: str) -> Rows:
    for i in count(1):
        yield [side, str(i), 'field with "quotes", spaces and café']


def interleave(readers: list[Rows]) -> Rows:
    for group in zip_longest(*readers):
        for row in group:
            if row is not None:
                yield row


@contextmanager
def population(paths: list[Path]) -> Iterator[tuple[list[str], Rows, Rows]]:
    if not paths:
        yield ["side", "number", "extra"], synthetic("A"), synthetic("B")
        return
    with ExitStack() as stack:
        readers = [
            csv.reader(
                stack.enter_context(p.open(encoding="utf-8-sig", newline="")),
                strict=True,
            )
            for p in paths
        ]
        headers = [read_flight_header(reader) for reader in readers]
        if any(set(h) != set(headers[0]) for h in headers):
            raise ValueError("Incompatible source columns")
        aligned = [
            align(reader, [h.index(k) for k in headers[0]])
            for reader, h in zip(readers, headers, strict=True)
        ]
        yield headers[0], interleave(aligned[::2]), interleave(aligned[1::2])


def align(reader: Rows, indices: list[int]) -> Rows:
    for row in reader:
        if len(row) != len(indices):
            raise ValueError("Invalid source width")
        yield [row[i] for i in indices]


@dataclass(frozen=True)
class Fixture:
    left: Path
    right: Path
    left_id: str
    right_id: str
    size: int
    copies: int

    def winner(self, source: str, row: int) -> tuple[str, int]:
        """The suffix of A equals the prefix of B. Lower source digest wins."""
        offset = self.size - self.copies
        if source == self.left_id and row > offset and self.right_id < source:
            return self.right_id, row - offset
        if source == self.right_id and row <= self.copies and self.left_id < source:
            return self.left_id, row + offset
        return source, row


def make_fixture(folder: Path, paths: list[Path], rows: int, overlap: int) -> Fixture:
    size = rows // 2
    copies = size * overlap // 100
    left, right = folder / "a.csv", folder / "b.csv"
    with (
        population(paths) as (header, a, b),
        left.open("x", encoding="utf-8", newline="") as first,
        right.open("x", encoding="utf-8", newline="") as second,
    ):
        write_a, write_b = csv.writer(first), csv.writer(second)
        write_a.writerow(header)
        write_b.writerow(header[::-1])
        for i in range(size):
            values = next(a, None)
            if values is None:
                raise ValueError("Insufficient rows for source A")
            write_a.writerow(values)
            if i >= size - copies:
                write_b.writerow(values[::-1])
        for _ in range(size - copies):
            values = next(b, None)
            if values is None:
                raise ValueError("Insufficient rows for source B")
            write_b.writerow(values[::-1])
    return Fixture(
        left, right, calculate_sha256(left), calculate_sha256(right), size, copies
    )


def scan(case: Fixture, connection: sqlite3.Connection, *, control: bool) -> int:
    retained = 0
    for digest, path in sorted(
        ((case.left_id, case.left), (case.right_id, case.right))
    ):
        with path.open(encoding="utf-8", newline="") as stream:
            reader = csv.reader(stream, strict=True)
            header = next(reader)
            indices = sorted(range(len(header)), key=header.__getitem__)
            count = 0
            for count, values in enumerate(reader, start=1):
                record = {"source_sha256": digest, "source_row": count}
                result = _lineage_record(connection, record, values, indices)
                original = digest, count
                expected = case.winner(digest, count)
                if control:
                    expected = original
                winner = result["retained_source_sha256"], result["retained_source_row"]
                if (
                    winner != expected
                    or result["retained"] != (expected == original)
                    or (result["source_sha256"], result["source_row"]) != original
                ):
                    raise ValueError(f"Incorrect lineage for {digest} at row {count}")
                retained += result["retained"]
            if count != case.size:
                raise ValueError("Fixture row count changed")
    return retained


@dataclass(frozen=True)
class Measurement:
    wall_seconds: float
    cpu_seconds: float
    rows_per_second: float
    read_bytes: int
    write_bytes: int
    sqlite_bytes: int
    retained: int


def measure(case: Fixture, folder: Path, *, control: bool) -> Measurement:
    process = psutil.Process()
    with ExitStack() as stack:
        if control:
            # Only the insert call is intercepted. The production function stays intact.
            connection = cast(sqlite3.Connection, NoIndex())
        else:
            connection = stack.enter_context(
                closing(sqlite3.connect(folder / "seen.sqlite3"))
            )
            connection.execute(SCHEMA)
        before = process.io_counters()
        cpu_start = process_time()
        start = perf_counter()
        retained = scan(case, connection, control=control)
        elapsed = perf_counter() - start
        cpu = process_time() - cpu_start
        after = process.io_counters()
        sqlite_bytes = 0
        if not control:
            pages = connection.execute("PRAGMA page_count").fetchone()[0]
            sqlite_bytes = pages * connection.execute("PRAGMA page_size").fetchone()[0]
            if (
                retained != 2 * case.size - case.copies
                or connection.execute("SELECT count(*) FROM seen").fetchone()[0]
                != retained
            ):
                raise ValueError("SQLite row count does not reconcile")
    return Measurement(
        elapsed,
        cpu,
        2 * case.size / elapsed,
        after.read_bytes - before.read_bytes,
        after.write_bytes - before.write_bytes,
        sqlite_bytes,
        retained,
    )


def compare(case: Fixture, folder: Path, repeat: int) -> dict[str, object]:
    trials: list[dict[str, Measurement]] = []
    for i in range(repeat):
        pair: dict[str, Measurement] = {}
        order = ("control", "sqlite") if i % 2 == 0 else ("sqlite", "control")
        for mode in order:
            with tempfile.TemporaryDirectory(dir=folder) as work:
                pair[mode] = measure(case, Path(work), control=mode == "control")
        trials.append(pair)
    return {
        "input_rows": 2 * case.size,
        "source_rows": case.size,
        "shared_rows": case.copies,
        "excluded_fraction": case.copies / (2 * case.size),
        "fixture_bytes": case.left.stat().st_size + case.right.stat().st_size,
        "source_sha256": [case.left_id, case.right_id],
        "median_control_seconds": median(t["control"].wall_seconds for t in trials),
        "median_sqlite_seconds": median(t["sqlite"].wall_seconds for t in trials),
        "median_paired_delta_seconds": median(
            t["sqlite"].wall_seconds - t["control"].wall_seconds for t in trials
        ),
        "trials": [{k: asdict(v) for k, v in t.items()} for t in trials],
    }


def benchmark(
    batch: Path | None, output: Path, rows: list[int], overlaps: list[int], repeat: int
) -> None:
    if repeat < 1 or not rows or not overlaps:
        raise ValueError("Specify at least one scenario and one repetition")
    if any(n < 2 or n % 2 for n in rows) or any(p < 0 or p > 100 for p in overlaps):
        raise ValueError("Use even positive row counts and overlap from 0 to 100")
    if len(set(rows)) != len(rows) or len(set(overlaps)) != len(overlaps):
        raise ValueError("Duplicate scenarios")
    if any((n // 2) * p % 100 for n in rows for p in overlaps):
        raise ValueError("Overlap must yield a whole number of shared rows per file")
    if output.exists():
        raise FileExistsError(output)
    paths = verified_inputs(batch) if batch else []
    output.mkdir(parents=True)
    environment = {
        "started_at": datetime.now(UTC).isoformat(),
        "batch": batch.name if batch else None,
        "python": platform.python_version(),
        "sqlite": sqlite3.sqlite_version,
        "platform": platform.platform(),
        "logical_cpus": psutil.cpu_count(),
        "ram_bytes": psutil.virtual_memory().total,
        "repeat": repeat,
        "rows": rows,
        "overlap_percent": overlaps,
    }
    save(output / "environment.json", environment)
    for n in rows:
        for overlap in overlaps:
            with tempfile.TemporaryDirectory(dir=output) as work:
                case = make_fixture(Path(work), paths, n, overlap)
                result = compare(case, Path(work), repeat)
                save(
                    output / f"rows-{n}-overlap-{overlap}.json",
                    {"overlap_percent": overlap, **result},
                )
                print(
                    f"{n:,} rows, {overlap}% overlap, medians (s) "
                    f"control={result['median_control_seconds']:.4f}, "
                    f"SQLite={result['median_sqlite_seconds']:.4f}, "
                    f"paired delta={result['median_paired_delta_seconds']:.4f}",
                    flush=True,
                )


def save(path: Path, result: Mapping[str, object]) -> None:
    with path.open("x", encoding="utf-8") as out:
        json.dump(result, out, indent=2, allow_nan=False)
        out.write("\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    inputs = parser.add_mutually_exclusive_group(required=True)
    inputs.add_argument(
        "--batch", type=Path, help="Verified Gold batch with distinct, accepted rows"
    )
    inputs.add_argument(
        "--synthetic",
        action="store_true",
        help="Generate small deterministic test records",
    )
    parser.add_argument(
        "--output", type=Path, required=True, help="New directory for benchmark results"
    )
    parser.add_argument(
        "--rows",
        type=int,
        nargs="+",
        default=[10_000],
        help="Total rows across both files",
    )
    parser.add_argument(
        "--overlap",
        type=int,
        nargs="+",
        default=[0, 1, 10, 50, 100],
        help="Percent of each file shared with the other",
    )
    parser.add_argument("--repeat", type=int, default=3)
    args = parser.parse_args()
    try:
        benchmark(args.batch, args.output, args.rows, args.overlap, args.repeat)
    except FileExistsError as exc:
        parser.error(f"Output already exists: {exc}")
    except (ValueError, FileNotFoundError) as exc:
        parser.error(str(exc))
