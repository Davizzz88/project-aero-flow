"""Compare Gold's SQLite deduplication with isolated experimental alternatives."""

import argparse
import csv
import json
import platform
import sqlite3
import tempfile
from collections.abc import Iterator, Mapping
from contextlib import ExitStack, closing, contextmanager
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime
from itertools import combinations, count, zip_longest
from pathlib import Path
from statistics import median
from time import perf_counter, process_time
from typing import Any, BinaryIO, Literal, cast

import psutil
import pyarrow.compute as pc
import pyarrow.parquet as pq

from aeroflow.contract_versions import CURRENT_SILVER_VERSION
from aeroflow.gold.prepare import _lineage_record, verify_gold
from aeroflow.infrastructure.catalog import DIGEST
from aeroflow.infrastructure.checksum import calculate_sha256
from aeroflow.ingestion.bronze import verify_bronze
from aeroflow.ingestion.local import ingest_local
from aeroflow.validation.silver import build_silver, read_flight_header, verify_silver

# Mirror _prepare's private, temporary schema. Keep the normal SQLite defaults.
SCHEMA = "CREATE TABLE seen (hash BLOB, raw TEXT, source TEXT, row INTEGER, PRIMARY KEY(hash, raw))"
type Rows = Iterator[list[str]]
type Alternative = Literal["control", "compact", "coverage"]
type Mode = Literal["sqlite", "combined"] | Alternative


class NoIndex:
    """Let _lineage_record do all its normal preparation and report every row as new."""

    rowcount = 1

    def execute(self, sql: str, parameters: tuple[object, ...]) -> NoIndex:
        if not sql.startswith("INSERT OR IGNORE INTO seen "):
            raise ValueError("Unexpected SQL in the no-index control")
        return self


class CompactIndex:
    """Adapt Gold's two SQL calls to a non-unique index and an append-only payload."""

    def __init__(self, db: sqlite3.Connection, payload: BinaryIO):
        self.db = db
        self.payload = payload
        self.end = 0
        self.read_bytes = 0
        self.comparisons = 0
        self._winner: tuple[str, int] | None = None
        self._reading = False
        db.execute(
            "CREATE TABLE seen (pos INTEGER PRIMARY KEY, hash BLOB NOT NULL, "
            "size INTEGER NOT NULL, source TEXT NOT NULL, row INTEGER NOT NULL)"
        )
        db.execute("CREATE INDEX by_hash ON seen(hash)")

    def find_or_add(
        self, digest: bytes, raw: str, source: str, row: int
    ) -> tuple[str, int] | None:
        data = raw.encode("utf-8")
        candidates = self.db.execute(
            "SELECT pos, size, source, row FROM seen WHERE hash=?", (digest,)
        )
        for pos, size, original_source, ordinal in candidates:
            self._reading = True
            self.payload.seek(pos)
            stored = self.payload.read(size)
            if len(stored) != size:
                raise ValueError("Truncated compact index payload")
            self.read_bytes += size
            self.comparisons += 1
            if stored == data:
                return original_source, ordinal

        if self._reading:
            self.payload.seek(self.end)
            self._reading = False
        if self.payload.write(data) != len(data):
            raise OSError("Incomplete compact index write")
        self.db.execute(
            "INSERT INTO seen VALUES (?, ?, ?, ?, ?)",
            (self.end, digest, len(data), source, row),
        )
        self.end += len(data)
        return None

    # Keep canonicalization, hashing and lineage construction in _lineage_record.
    def execute(
        self, sql: str, parameters: tuple[bytes, str, str, int] | tuple[bytes, str]
    ) -> CompactIndex:
        if (
            sql == "INSERT OR IGNORE INTO seen VALUES (?, ?, ?, ?)"
            and len(parameters) == 4
        ):
            self._winner = self.find_or_add(*parameters)
        elif (
            sql != "SELECT source, row FROM seen WHERE hash=? AND raw=?"
            or len(parameters) != 2
        ):
            raise ValueError("Unexpected SQL in the compact index experiment")
        return self

    @property
    def rowcount(self) -> int:
        return int(self._winner is None)

    def fetchone(self) -> tuple[str, int]:
        if self._winner is None:
            raise ValueError("No exact match for the current row")
        return self._winner


@dataclass(frozen=True)
class SilverEvidence:
    path: Path
    digest: str
    rows: int
    duplicates: int

    @classmethod
    def verified(
        cls,
        folder: Path,
        digest: str,
        rows: int,
        artifacts: Mapping[str, str] | None = None,
    ) -> SilverEvidence:
        manifest = verify_silver(folder, digest)
        if artifacts is not None and manifest["artifacts_sha256"] != artifacts:
            raise ValueError("Silver artifacts differ from the Gold batch")
        counts = manifest["counts"]
        if counts["silver"] != rows or counts["quarantine"]:
            raise ValueError("Expected a fully accepted sample of the specified size")
        return cls(
            folder / "silver.parquet", digest, rows, counts["exact_duplicate_rows"]
        )


@dataclass(frozen=True)
class Coverage:
    decision: str
    distinct_dates: int
    overlapping_pairs: int


def check_coverage(sources: list[SilverEvidence]) -> Coverage:
    """Only verified, disjoint sources with no internal copies may skip the index."""
    dates: list[set[date]] = []
    duplicates = False
    if not sources:
        return Coverage("incomplete", 0, 0)
    for source in sources:
        days: set[date] = set()
        rows = 0
        duplicates |= source.duplicates > 0
        with pq.ParquetFile(source.path) as parquet:
            for batch in parquet.iter_batches(
                columns=["FlightDate", "is_exact_duplicate", "source_sha256"]
            ):
                if any(col.null_count for col in batch.columns):
                    return Coverage("incomplete", 0, 0)
                if pc.unique(batch.column("source_sha256")).to_pylist() != [
                    source.digest
                ]:
                    raise ValueError("Silver record provenance mismatch")
                days.update(pc.unique(batch.column("FlightDate")).to_pylist())
                duplicates |= bool(pc.any(batch.column("is_exact_duplicate")).as_py())
                rows += batch.num_rows
        if rows != source.rows or not days:
            return Coverage("incomplete", 0, 0)
        dates.append(days)
    overlaps = sum(not a.isdisjoint(b) for a, b in combinations(dates, 2))
    reason = "shared_date" if overlaps else "disjoint"
    if duplicates:
        reason = "internal_duplicate"
    return Coverage(reason, len(set.union(*dates)), overlaps)


def verified_population(
    batch: Path, *, coverage: bool
) -> tuple[list[Path], list[SilverEvidence]]:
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
    evidence = []
    if coverage:
        for item in manifest["identity"]["sources"]:
            digest = item["sha256"]
            folder = (
                batch.parent.parent / "silver" / f"{digest}-v{CURRENT_SILVER_VERSION}"
            )
            evidence.append(
                SilverEvidence.verified(
                    folder,
                    digest,
                    manifest["source_counts"][digest]["silver"],
                    item["artifacts"],
                )
            )
    return paths, evidence


def verified_inputs(batch: Path) -> list[Path]:
    return verified_population(batch, coverage=False)[0]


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


def fixture_evidence(case: Fixture, folder: Path) -> list[SilverEvidence]:
    sources = []
    for path, digest in ((case.left, case.left_id), (case.right, case.right_id)):
        bronze = ingest_local(path, folder / "bronze", "Gold coverage benchmark")
        if bronze.stem != digest:
            raise ValueError("Fixture changed during ingestion")
        silver = build_silver(bronze, folder / "silver")
        sources.append(SilverEvidence.verified(silver, digest, case.size))
    return sources


def lineage_record(
    connection: sqlite3.Connection | None,
    record: dict[str, Any],
    values: list[str],
    indices: list[int],
) -> dict[str, Any]:
    if connection is not None:
        return _lineage_record(connection, record, values, indices)
    if len(values) != len(indices):
        raise ValueError("Accepted row has inconsistent field count")
    return dict(
        record,
        retained=True,
        retained_source_sha256=record["source_sha256"],
        retained_source_row=record["source_row"],
    )


def scan(case: Fixture, connection: sqlite3.Connection | None, *, control: bool) -> int:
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
                result = lineage_record(connection, record, values, indices)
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
    payload_bytes: int
    payload_read_bytes: int
    payload_comparisons: int
    storage_bytes: int
    coverage: Coverage | None
    coverage_seconds: float
    temporary_bytes: int


def index_for(
    mode: Mode, coverage: Coverage | None
) -> Literal["direct", "compact", "sqlite", "control"]:
    if mode == "coverage" or mode == "combined":
        if coverage is None:
            raise ValueError("Missing coverage check")
        if coverage.decision == "disjoint":
            return "direct"
        return "compact" if mode == "combined" else "sqlite"
    return mode


def measure(
    case: Fixture,
    folder: Path,
    mode: Mode,
    evidence: list[SilverEvidence] | None = None,
) -> Measurement:
    process = psutil.Process()
    compact = None
    db = None
    coverage = None
    coverage_seconds = 0.0
    connection: sqlite3.Connection | None
    with ExitStack() as stack:
        # In coverage pairs both timers include any database setup.
        before = process.io_counters()
        cpu_start = process_time()
        start = perf_counter()
        if mode in ("coverage", "combined"):
            if evidence is None or sorted(
                (s.digest, s.rows) for s in evidence
            ) != sorted([(case.left_id, case.size), (case.right_id, case.size)]):
                raise ValueError("Silver evidence must match both fixture sources")
            coverage = check_coverage(evidence)
            coverage_seconds = perf_counter() - start
        index = index_for(mode, coverage)
        if index == "direct":
            connection = None
        elif index == "control":
            # Only the insert call is intercepted. The production function stays intact.
            connection = cast(sqlite3.Connection, NoIndex())
        else:
            db = stack.enter_context(closing(sqlite3.connect(folder / "seen.sqlite3")))
            if index == "compact":
                payload = stack.enter_context((folder / "rows.bin").open("x+b"))
                compact = CompactIndex(db, payload)
                connection = cast(sqlite3.Connection, compact)
            else:
                db.execute(SCHEMA)
                connection = db
        if evidence is None:
            # Preserve the original control and compact runs' timing boundary.
            before = process.io_counters()
            cpu_start = process_time()
            start = perf_counter()
        retained = scan(case, connection, control=mode == "control")
        if compact:
            compact.payload.flush()
        elapsed = perf_counter() - start
        cpu = process_time() - cpu_start
        after = process.io_counters()
        sqlite_bytes = 0
        payload_bytes = 0
        if compact:
            payload_bytes = (folder / "rows.bin").stat().st_size
            if payload_bytes != compact.end or compact.comparisons < case.copies:
                raise ValueError("Compact index payload does not reconcile")
        if mode != "control" and retained != 2 * case.size - case.copies:
            raise ValueError("Retained row count does not reconcile")
        if db is not None:
            pages = db.execute("PRAGMA page_count").fetchone()[0]
            sqlite_bytes = pages * db.execute("PRAGMA page_size").fetchone()[0]
            if db.execute("SELECT count(*) FROM seen").fetchone()[0] != retained:
                raise ValueError("SQLite row count does not reconcile")
        # Logical database and payload sizes plus live SQLite side files.
        temporary_bytes = (
            sqlite_bytes
            + payload_bytes
            + sum(path.stat().st_size for path in folder.glob("seen.sqlite3-*"))
        )
    return Measurement(
        elapsed,
        cpu,
        2 * case.size / elapsed,
        after.read_bytes - before.read_bytes,
        after.write_bytes - before.write_bytes,
        sqlite_bytes,
        retained,
        payload_bytes,
        compact.read_bytes if compact else 0,
        compact.comparisons if compact else 0,
        sqlite_bytes + payload_bytes,
        coverage,
        coverage_seconds,
        temporary_bytes,
    )


def compare(
    case: Fixture,
    folder: Path,
    repeat: int,
    other: Alternative,
) -> dict[str, object]:
    trials: list[dict[str, Measurement]] = []
    evidence = fixture_evidence(case, folder) if other == "coverage" else None
    modes: tuple[Mode, Mode] = (
        ("control", "sqlite") if other == "control" else ("sqlite", other)
    )
    for i in range(repeat):
        pair: dict[str, Measurement] = {}
        order = modes if i % 2 == 0 else modes[::-1]
        for mode in order:
            with tempfile.TemporaryDirectory(dir=folder) as work:
                pair[mode] = measure(case, Path(work), mode, evidence)
        trials.append(pair)
    if evidence is not None and (
        calculate_sha256(case.left),
        calculate_sha256(case.right),
    ) != (
        case.left_id,
        case.right_id,
    ):
        raise ValueError("Fixture changed during measurement")
    return {
        "input_rows": 2 * case.size,
        "source_rows": case.size,
        "shared_rows": case.copies,
        "excluded_fraction": case.copies / (2 * case.size),
        "fixture_bytes": case.left.stat().st_size + case.right.stat().st_size,
        "source_sha256": [case.left_id, case.right_id],
        f"median_{other}_seconds": median(t[other].wall_seconds for t in trials),
        "median_sqlite_seconds": median(t["sqlite"].wall_seconds for t in trials),
        "median_paired_delta_seconds": median(
            t["sqlite"].wall_seconds - t[other].wall_seconds for t in trials
        ),
        "trials": [{k: asdict(v) for k, v in t.items()} for t in trials],
    }


def validate_scenarios(rows: list[int], overlaps: list[int], repeat: int) -> None:
    if repeat < 1 or not rows or not overlaps:
        raise ValueError("Specify at least one scenario and one repetition")
    if any(n < 2 or n % 2 for n in rows) or any(p < 0 or p > 100 for p in overlaps):
        raise ValueError("Use even positive row counts and overlap from 0 to 100")
    if len(set(rows)) != len(rows) or len(set(overlaps)) != len(overlaps):
        raise ValueError("Duplicate scenarios")
    if any((n // 2) * p % 100 for n in rows for p in overlaps):
        raise ValueError("Overlap must yield a whole number of shared rows per file")


def benchmark(
    batch: Path | None,
    output: Path,
    rows: list[int],
    overlaps: list[int],
    repeat: int,
    *,
    compact: bool = False,
    coverage: bool = False,
) -> None:
    if coverage and (compact or batch is None):
        raise ValueError("Date coverage requires a verified batch without --compact")
    validate_scenarios(rows, overlaps, repeat)
    if output.exists():
        raise FileExistsError(output)
    paths, evidence = (
        verified_population(batch, coverage=coverage) if batch else ([], [])
    )
    output.mkdir(parents=True)
    other: Alternative = "coverage" if coverage else "compact" if compact else "control"
    environment = {
        "comparison": f"sqlite - {other}",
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
    if coverage:
        durations = []
        decisions = []
        for _ in range(repeat):
            start = perf_counter()
            decisions.append(check_coverage(evidence))
            durations.append(perf_counter() - start)
        if len(set(decisions)) != 1:
            raise ValueError("Inconsistent coverage across repetitions")
        save(
            output / "batch-coverage.json",
            {
                "sources": len(evidence),
                "rows": sum(s.rows for s in evidence),
                "source_pairs": len(evidence) * (len(evidence) - 1) // 2,
                "seconds": durations,
                "median_seconds": median(durations),
                **asdict(decisions[0]),
            },
        )
    for n in rows:
        for overlap in overlaps:
            with tempfile.TemporaryDirectory(dir=output) as work:
                case = make_fixture(Path(work), paths, n, overlap)
                result = compare(case, Path(work), repeat, other)
                save(
                    output / f"rows-{n}-overlap-{overlap}.json",
                    {"overlap_percent": overlap, **result},
                )
                print(
                    f"{n:,} rows, {overlap}% overlap, medians (s) "
                    f"{other}={result[f'median_{other}_seconds']:.4f}, "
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
    alternatives = parser.add_mutually_exclusive_group()
    alternatives.add_argument(
        "--compact",
        action="store_true",
        help="Pair current SQLite with a compact index and exact byte comparison",
    )
    alternatives.add_argument(
        "--coverage",
        action="store_true",
        help="Check verified Silver dates and internal copies before deciding whether to use SQLite (requires --batch)",
    )
    args = parser.parse_args()
    try:
        benchmark(
            args.batch,
            args.output,
            args.rows,
            args.overlap,
            args.repeat,
            compact=args.compact,
            coverage=args.coverage,
        )
    except FileExistsError as exc:
        parser.error(f"Output already exists: {exc}")
    except (ValueError, FileNotFoundError) as exc:
        parser.error(str(exc))
