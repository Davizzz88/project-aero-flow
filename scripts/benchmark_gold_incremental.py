"""Compare full and incremental monthly Gold snapshots in a temporary workspace."""

import argparse
import csv
import platform
import tempfile
from collections import defaultdict
from dataclasses import dataclass
from itertools import islice
from pathlib import Path
from statistics import median
from time import perf_counter
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from aeroflow.contract_versions import CURRENT_GOLD_VERSION, gold_contract
from aeroflow.gold.prepare import Source, prepare_gold, verify_gold
from aeroflow.infrastructure.checksum import calculate_sha256
from aeroflow.ingestion.local import ingest_local
from aeroflow.validation.silver import build_silver, read_flight_header, verify_silver
from scripts.benchmark_gold_dedup import save, verified_population

CONTRACT = gold_contract(CURRENT_GOLD_VERSION)


@dataclass(frozen=True)
class MonthlySource:
    files: Source
    month: str
    columns: frozenset[str]
    identity: tuple[str, str, str]
    needs_exact: bool

    @classmethod
    def inspect(cls, files: Source) -> MonthlySource:
        digest = files.bronze.stem
        manifest = verify_silver(files.silver, digest)
        with files.bronze.open(encoding="utf-8-sig", newline="") as stream:
            columns = frozenset(read_flight_header(csv.reader(stream, strict=True)))
        data = pq.read_table(
            files.silver / "silver.parquet",
            columns=["FlightDate", "source_sha256", "is_exact_duplicate"],
        )
        if any(col.null_count for col in data.columns) or pc.unique(
            data["source_sha256"]
        ).to_pylist() != [digest]:
            raise ValueError("Expected nonempty Silver with complete provenance")
        months = {
            day.strftime("%Y-%m") for day in pc.unique(data["FlightDate"]).to_pylist()
        }
        if len(months) != 1:
            raise ValueError("This experiment requires one calendar month per source")
        artifacts = manifest["artifacts_sha256"]
        identity = (
            digest,
            artifacts["silver.parquet"],
            artifacts["quarantine.parquet"],
        )
        counts = manifest["counts"]
        exact = bool(
            counts["exact_duplicate_rows"]
            or counts["quarantine"]
            or pc.any(data["is_exact_duplicate"]).as_py()
        )
        return cls(files, months.pop(), columns, identity, exact)


@dataclass(frozen=True)
class Partition:
    sources: tuple[MonthlySource, ...]
    folder: Path
    counts: dict[str, dict[str, int]]
    hashes: dict[str, str]

    def verify(self) -> None:
        for name, digest in self.hashes.items():
            if calculate_sha256(self.folder / name) != digest:
                raise ValueError(f"Partition changed: {name}")


type Snapshot = dict[str, Partition]


def write_unique(source: MonthlySource, folder: Path) -> dict[str, dict[str, int]]:
    """A sole verified source without copies or quarantine retains every row."""
    folder.mkdir(parents=True)
    facts = pq.read_table(source.files.silver / "silver.parquet")
    retained = pa.repeat(True, len(facts))
    lineage = pa.Table.from_arrays(
        [*facts.columns, retained, facts["source_sha256"], facts["source_row"]],
        schema=CONTRACT.lineage_schema,
    )
    pq.write_table(facts, folder / "facts.parquet", row_group_size=10_000)
    pq.write_table(lineage, folder / "lineage.parquet", row_group_size=10_000)
    pq.write_table(
        CONTRACT.quarantine_schema.empty_table(), folder / "quarantine.parquet"
    )
    n = len(facts)
    return {
        source.files.bronze.stem: {
            "input": n,
            "silver": n,
            "quarantine": 0,
            "retained": n,
            "excluded_exact_duplicates": 0,
        }
    }


def build(
    sources: list[MonthlySource], root: Path, previous: Snapshot | None = None
) -> Snapshot:
    """Only reuse an unchanged set of verified Bronze and Silver identities."""
    if len({s.columns for s in sources}) != 1 or len(
        {s.identity[0] for s in sources}
    ) != len(sources):
        raise ValueError("Expected distinct sources with compatible headers")
    groups: dict[str, list[MonthlySource]] = defaultdict(list)
    for source in sorted(sources, key=lambda s: s.identity):
        groups[source.month].append(source)
    result = {}
    for month, group in sorted(groups.items()):
        old = previous.get(month) if previous else None
        if old and old.sources == tuple(group):
            result[month] = old
            continue
        folder = root / month
        if len(group) == 1 and not group[0].needs_exact:
            counts = write_unique(group[0], folder)
        else:
            folder = prepare_gold([s.files for s in group], folder)
            counts = verify_gold(folder)["source_counts"]
        hashes = {name: calculate_sha256(folder / name) for name in CONTRACT.artifacts}
        result[month] = Partition(tuple(group), folder, counts, hashes)
    return result


def compare_gold(snapshot: Snapshot, reference: Path) -> None:
    """Compare the typed values in source order, including every lineage field."""
    manifest = verify_gold(reference)
    if {k: v for part in snapshot.values() for k, v in part.counts.items()} != manifest[
        "source_counts"
    ]:
        raise ValueError("Source totals differ from Gold")
    for part in snapshot.values():
        for name, schema in CONTRACT.artifacts.items():
            expected = pq.read_table(
                reference / name, filters=[("source_sha256", "in", list(part.counts))]
            )
            actual = pq.read_table(part.folder / name)
            if not actual.schema.equals(schema) or not actual.equals(expected):
                raise ValueError(f"Partition differs from Gold: {name}")


def measure(
    sources: list[MonthlySource],
    folder: Path,
    previous: Snapshot | None,
    reference: Path,
    expected: dict[str, dict[str, str]] | None,
) -> tuple[dict[str, Any], dict[str, dict[str, str]]]:
    start = perf_counter()
    result = build(sources, folder, previous)
    seconds = perf_counter() - start
    hashes = {m: p.hashes for m, p in result.items()}
    if expected is None:
        compare_gold(result, reference)
    elif hashes != expected:
        raise ValueError("Partition bytes differ from the verified rebuild")
    changed = {
        m: p for m, p in result.items() if not previous or p is not previous.get(m)
    }
    return {
        "seconds": seconds,
        "rebuilt": list(changed),
        "reused": sorted(result.keys() - changed.keys()),
        "input_rows_rebuilt": sum(
            c["input"] for p in changed.values() for c in p.counts.values()
        ),
        "new_parquet_bytes": sum(
            (p.folder / name).stat().st_size
            for p in changed.values()
            for name in CONTRACT.artifacts
        ),
    }, hashes


def experiment(
    prior: list[MonthlySource],
    incoming: MonthlySource,
    reference: Path,
    folder: Path,
    repeat: int,
) -> dict[str, Any]:
    start = perf_counter()
    base = build(prior, folder / "prior")
    base_seconds = perf_counter() - start
    for part in base.values():
        part.verify()
    pairs = []
    expected = None
    for i in range(repeat):
        pair = {}
        order = ("full", "incremental")
        for mode in order if i % 2 == 0 else reversed(order):
            with tempfile.TemporaryDirectory(dir=folder) as work:
                pair[mode], expected = measure(
                    [*prior, incoming],
                    Path(work),
                    base if mode == "incremental" else None,
                    reference,
                    expected,
                )
        pairs.append(pair)
        print(
            f"{incoming.month} pair {i + 1}: full={pair['full']['seconds']:.3f}s incremental={pair['incremental']['seconds']:.3f}s",
            flush=True,
        )
    for part in base.values():
        part.verify()
    gold = verify_gold(reference)
    return {
        "batch_id": gold["batch_id"],
        "counts": gold["counts"],
        "incoming_month": incoming.month,
        "prior_seconds": base_seconds,
        "median_full_seconds": median(t["full"]["seconds"] for t in pairs),
        "median_incremental_seconds": median(
            t["incremental"]["seconds"] for t in pairs
        ),
        "median_paired_delta_seconds": median(
            t["full"]["seconds"] - t["incremental"]["seconds"] for t in pairs
        ),
        "trials": pairs,
    }


def late_sample(
    sources: list[MonthlySource], folder: Path, size: int
) -> tuple[list[MonthlySource], MonthlySource, Path]:
    """Two partially overlapping samples of January, with the smaller digest arriving last."""
    samples = []
    for i, source in enumerate([sources[0], *sources]):
        path = folder / f"sample-{i}.csv"
        with (
            source.files.bronze.open(encoding="utf-8-sig", newline="") as stream,
            path.open("x", encoding="utf-8", newline="") as out,
        ):
            reader = csv.reader(stream, strict=True)
            writer = csv.writer(out)
            header = read_flight_header(reader)
            step = -1 if i == 0 else 1
            writer.writerow(header[::step])
            start = size // 2 if i == 0 else 0
            rows = list(islice(reader, start, start + size))
            if len(rows) != size:
                raise ValueError("Insufficient rows for the late sample")
            writer.writerows(row[::step] for row in rows)
        bronze = ingest_local(path, folder / "bronze", "Monthly benchmark sample")
        samples.append(
            MonthlySource.inspect(
                Source(bronze, build_silver(bronze, folder / "silver"))
            )
        )
    late, original = sorted(samples[:2], key=lambda s: s.identity)
    prior = [original, *samples[2:]]
    reference = prepare_gold([s.files for s in samples], folder / "reference")
    counts = verify_gold(reference)["source_counts"]
    if (
        counts[original.identity[0]]["excluded_exact_duplicates"] != size // 2
        or counts[late.identity[0]]["retained"] != size
    ):
        raise ValueError("Late sample did not change the expected winners")
    return prior, late, reference


def benchmark(batch: Path, output: Path, repeat: int, size: int) -> None:
    if repeat < 1 or size < 2 or size % 2:
        raise ValueError(
            "Use positive repetitions and an even sample size of at least two"
        )
    if output.exists():
        raise FileExistsError(output)
    paths, evidence = verified_population(batch, coverage=True)
    sources = [
        MonthlySource.inspect(Source(path, item.path.parent))
        for path, item in zip(
            paths, sorted(evidence, key=lambda s: s.digest), strict=True
        )
    ]
    sources.sort(key=lambda s: s.month)
    if len(sources) != 12 or [s.month for s in sources] != [
        f"{sources[0].month[:4]}-{i:02}" for i in range(1, 13)
    ]:
        raise ValueError("Expected twelve monthly sources from one year")
    output.mkdir(parents=True)
    save(
        output / "environment.json",
        {
            "python": platform.python_version(),
            "pyarrow": pa.__version__,
            "platform": platform.platform(),
            "repeat": repeat,
            "sample_rows_per_source": size,
            "batch": batch.name,
        },
    )
    with tempfile.TemporaryDirectory(dir=output) as work:
        save(
            output / "december.json",
            experiment(sources[:-1], sources[-1], batch, Path(work), repeat),
        )
    with tempfile.TemporaryDirectory(dir=output) as work:
        prior, late, reference = late_sample(sources, Path(work), size)
        save(
            output / "late.json", experiment(prior, late, reference, Path(work), repeat)
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batch", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--sample-rows", type=int, default=1000)
    args = parser.parse_args()
    benchmark(args.batch, args.output, args.repeat, args.sample_rows)
