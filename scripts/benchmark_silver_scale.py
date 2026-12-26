"""Build one large Silver source and compare its rows with verified monthly data."""

import argparse
import csv
import json
import multiprocessing
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict
from itertools import islice
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from aeroflow.ingestion.bronze import verify_bronze
from aeroflow.ingestion.local import ingest_local
from aeroflow.validation.silver import build_silver, verify_silver
from scripts.benchmark_memory import measure
from scripts.benchmark_silver_year import Limits, experiment
from scripts.benchmark_year import save
from scripts.compare_gold_years import read

TAIL = "TEST713"


def fixture(reference: Path, path: Path, n: int) -> list[tuple[Path, int]]:
    """Use the single-line BTS export. Keep original fields and append three controls."""
    remaining = n - 3
    if remaining < 1:
        raise ValueError("Need at least four rows")
    sources = []
    header = first = b""
    with path.open("xb") as output:
        for stage in read(reference, "fresh")["execution"]["stages"]:
            if stage["stage"] != "silver":
                continue
            digest = stage["file_id"]
            bronze = reference / "bronze" / f"{digest}.raw"
            verify_bronze(bronze)
            batch = reference / "silver" / f"{digest}-v7"
            counts = verify_silver(batch, digest)["counts"]
            if (
                counts["quarantine"]
                or counts["candidate_key_repeated_rows"]
                or counts["exact_duplicate_rows"]
            ):
                raise ValueError("Expected distinct accepted reference rows")
            take = min(remaining, counts["input"])
            if not take:
                continue
            with bronze.open("rb") as f:
                current = f.readline()
                if not header:
                    header = current
                    output.write(header)
                    first = f.readline()
                    f.seek(len(header))
                if current != header or not header.endswith(b"\n"):
                    raise ValueError("Different source headers")
                output.writelines(islice(f, take))
                if take == counts["input"] and f.read(1):
                    raise ValueError("Expected one CSV record per physical line")
            sources.append((batch / "silver.parquet", take))
            remaining -= take
            if not remaining:
                break
        if remaining:
            raise ValueError("Insufficient reference rows")
        output.write(first)
    names = next(csv.reader([header.decode("utf-8-sig")]))
    changed = next(csv.reader([first.decode()]))
    changed[names.index("Tail_Number")] = TAIL
    with path.open("a", encoding="utf8", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(changed)
        writer.writerow(["wrong", "width"])
    return sources


def verify_rows(
    batch: Path, sources: list[tuple[Path, int]], n: int, digest: str
) -> None:
    """Compare in bounded slices, accounting for new source digest and ordinals."""
    with pq.ParquetFile(batch / "silver.parquet") as actual:
        blocks = actual.iter_batches(batch_size=10000)
        current = next(blocks)
        columns = current.schema.names[2:]
        first = current.slice(0, 1).to_pylist()[0]
        pos = 1
        for path, left in sources:
            with pq.ParquetFile(path) as ref:
                for expected in ref.iter_batches(batch_size=10000, columns=columns):
                    while expected.num_rows and left:
                        if not current.num_rows:
                            current = next(blocks)
                        size = min(current.num_rows, expected.num_rows, left)
                        piece = current.slice(0, size)
                        if not (
                            piece.select(columns).equals(expected.slice(0, size))
                            and pc.all(
                                pc.equal(piece.column("source_sha256"), digest)
                            ).as_py()
                            and piece.column("source_row").equals(
                                pa.array(range(pos, pos + size))
                            )
                        ):
                            raise ValueError(f"Mismatch at block starting at {pos}")
                        current = current.slice(size)
                        expected = expected.slice(size)
                        left -= size
                        pos += size
                    if not left:
                        break
                if left:
                    raise ValueError("Reference ended early")
        extra = current.to_pylist()
        for block in blocks:
            extra.extend(block.to_pylist())
    if pos != n - 2 or extra != [
        dict(
            first,
            source_row=n - 2,
            is_exact_duplicate=True,
            is_candidate_key_repeated=True,
        ),
        dict(first, source_row=n - 1, Tail_Number=TAIL, is_candidate_key_repeated=True),
    ]:
        raise ValueError("Repeat flags or control values differ")
    bad = pq.read_table(batch / "quarantine.parquet").to_pylist()
    if (
        len(bad) != 1
        or bad[0]["source_row"] != n
        or bad[0]["source_sha256"] != digest
        or bad[0]["reasons"] != ["row:column_count_mismatch"]
        or bad[0]["candidate_flight_key"] is not None
        or json.loads(bad[0]["raw_values_json"])["values"] != ["wrong", "width"]
    ):
        raise ValueError("Invalid quarantine control")


def run_one(reference: Path, output: Path, n: int, limits: Limits) -> dict[str, Any]:
    with TemporaryDirectory(dir=output) as folder:
        root = Path(folder)
        csv_path = root / "large.csv"
        sources = fixture(reference, csv_path, n)
        with measure() as bronze:
            path = ingest_local(csv_path, root / "bronze", "BTS scale fixture")
        print(n, "Bronze", round(bronze["wall_seconds"], 2), flush=True)
        with experiment(root, limits) as builds, measure() as silver:
            batch = build_silver(path, root / "silver")
        manifest = verify_silver(batch, path.stem)
        if manifest["counts"] != {
            "input": n,
            "silver": n - 1,
            "quarantine": 1,
            "exact_duplicate_rows": 1,
            "candidate_key_eligible": n - 1,
            "candidate_key_repeated_rows": 2,
        }:
            raise ValueError("Unexpected scale counts")
        verify_rows(batch, sources, n, path.stem)
        with experiment(root, limits) as reused, measure() as replay:
            if build_silver(path, root / "silver") != batch or reused:
                raise ValueError("Replay rebuilt Silver")
        return {
            "rows": n,
            "limits": asdict(limits),
            "bronze": bronze,
            "silver": silver,
            "replay": replay,
            "build": builds[0],
            "hashes": manifest["artifacts_sha256"],
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--rows", type=int, nargs="+", default=[1000000, 2000000, 5000000]
    )
    parser.add_argument("--rss-mib", type=int, default=Limits.rss_mib)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=False)
    for n in args.rows:
        with ProcessPoolExecutor(
            1, mp_context=multiprocessing.get_context("spawn")
        ) as pool:
            result = pool.submit(
                run_one, args.reference, args.output, n, Limits(rss_mib=args.rss_mib)
            ).result()
        save(args.output / f"rows-{n}.json", result)
        print(n, result["silver"], result["build"], flush=True)
