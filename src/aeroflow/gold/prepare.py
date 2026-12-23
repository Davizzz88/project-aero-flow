import csv
import hashlib
import json
import sqlite3
from collections.abc import Iterator, Sequence
from contextlib import ExitStack, closing
from dataclasses import dataclass
from itertools import zip_longest
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from aeroflow.contract_versions import CURRENT_GOLD_VERSION as GOLD_VERSION
from aeroflow.contract_versions import CURRENT_SILVER_VERSION as CONTRACT_VERSION
from aeroflow.contract_versions import GoldContract, gold_contract
from aeroflow.infrastructure.checksum import calculate_sha256
from aeroflow.infrastructure.observability import bind
from aeroflow.infrastructure.operations import checkpoint, stage
from aeroflow.infrastructure.runs import (
    BATCH_STAGE,
    publish_directory,
    run_recorded,
    staging_directory,
)
from aeroflow.ingestion.bronze import verify_bronze
from aeroflow.validation.silver import verify_silver
from aeroflow.validation.silver_schema import (
    QUARANTINE_SCHEMA,
    SILVER_SCHEMA,
)


@dataclass(frozen=True)
class Source:
    bronze: Path
    silver: Path


def _rows(path: Path) -> Iterator[dict[str, Any]]:
    for batch in pq.ParquetFile(path).iter_batches(batch_size=10_000):
        yield from batch.to_pylist()


def _same_silver_records(left: Source, right: Source) -> bool:
    missing = object()

    for name in ("silver.parquet", "quarantine.parquet"):
        pairs = zip_longest(
            _rows(left.silver / name), _rows(right.silver / name), fillvalue=missing
        )

        if any(a != b for a, b in pairs):
            return False

    return True


COUNT_FIELDS = (
    "input",
    "silver",
    "quarantine",
    "retained",
    "excluded_exact_duplicates",
)


def _balanced(counts: dict[str, int]) -> bool:
    return (
        all(type(counts.get(key)) is int and counts[key] >= 0 for key in COUNT_FIELDS)
        and counts["input"] == counts["silver"] + counts["quarantine"]
        and counts["silver"] == counts["retained"] + counts["excluded_exact_duplicates"]
    )


def verify_gold(destination: Path, batch_id: str | None = None) -> dict[str, Any]:
    """Check batch identity, source totals and Parquet artifacts before reuse."""
    if (
        destination.is_symlink()
        or destination.is_junction()
        or not destination.is_dir()
    ):
        raise ValueError("Unsafe Gold destination")

    manifest: dict[str, Any] = json.loads(
        (destination / "manifest.json").read_text(encoding="utf-8")
    )

    if batch_id is not None and manifest["batch_id"] != batch_id:
        raise ValueError("Gold manifest does not match requested batch")

    if manifest["gold_version"] != GOLD_VERSION:
        raise ValueError(
            f"Unsupported Gold contract v{manifest['gold_version']}; supported version is v{GOLD_VERSION}"
        )
    contract = gold_contract(GOLD_VERSION)

    identity = manifest["identity"]
    actual_id = hashlib.sha256(
        json.dumps(identity, sort_keys=True).encode()
    ).hexdigest()

    if actual_id != manifest["batch_id"] or identity["gold_version"] != GOLD_VERSION:
        raise ValueError("Gold manifest identity mismatch")

    if identity["silver_version"] != contract.silver_version:
        raise ValueError(
            f"Gold v{GOLD_VERSION} requires Silver v{contract.silver_version}"
        )

    counts = manifest["counts"]

    if not _balanced(counts):
        raise ValueError("Gold counts do not reconcile")

    source_digests = [entry["sha256"] for entry in identity["sources"]]
    per_source = manifest["source_counts"]

    if (
        len(set(source_digests)) != len(source_digests)
        or set(source_digests) != set(per_source)
        or any(not _balanced(item) for item in per_source.values())
        or any(
            sum(item[key] for item in per_source.values()) != counts[key]
            for key in COUNT_FIELDS
        )
    ):
        raise ValueError("Gold source counts do not reconcile")

    selected_copies = identity.get("selected_source_copies", {})

    if not isinstance(selected_copies, dict) or any(
        key not in per_source or type(value) is not int or value < 2
        for key, value in selected_copies.items()
    ):
        raise ValueError("Invalid Gold source selection counts")

    expected = {
        "facts.parquet": counts["retained"],
        "lineage.parquet": counts["silver"],
        "quarantine.parquet": counts["quarantine"],
    }

    for name, schema in contract.artifacts.items():
        path = destination / name

        if (
            path.is_symlink()
            or calculate_sha256(path) != manifest["artifacts_sha256"][name]
        ):
            raise ValueError(f"Gold checksum mismatch: {name}")

        parquet = pq.ParquetFile(path)

        if not parquet.schema_arrow.equals(schema, check_metadata=False) or (
            parquet.metadata.num_rows != expected[name]
        ):
            raise ValueError(f"Gold schema or count mismatch: {name}")
    return manifest


@stage("gold")
def prepare_gold(sources: Sequence[Source], gold_root: Path) -> Path:
    """Publish one verified, exactly deduplicated fact set and its lineage.

    Sources are compared by every parsed raw CSV field, aligned by header name.
    The retained copy is the first by source digest and record ordinal.
    """

    if not sources:
        raise ValueError("At least one Bronze/Silver pair is required")

    contract = gold_contract(GOLD_VERSION)

    if (
        CONTRACT_VERSION != contract.silver_version
        or not SILVER_SCHEMA.equals(contract.facts_schema, check_metadata=True)
        or not QUARANTINE_SCHEMA.equals(contract.quarantine_schema, check_metadata=True)
    ):
        raise ValueError(
            f"Gold v{GOLD_VERSION} requires Silver v{contract.silver_version} with its expected schemas"
        )

    verified: list[tuple[str, Source, dict[str, Any]]] = []

    for source in sources:
        digest = verify_bronze(source.bronze)
        manifest = verify_silver(source.silver, digest)
        verified.append((digest, source, manifest))

    verified.sort(
        key=lambda item: (
            item[0],
            json.dumps(item[2]["artifacts_sha256"], sort_keys=True),
        )
    )
    unique: list[tuple[str, Source, dict[str, Any]]] = []
    source_copies: dict[str, int] = {}

    for item in verified:
        digest, source, manifest = item
        source_copies[digest] = source_copies.get(digest, 0) + 1

        if unique and unique[-1][0] == digest:
            previous = unique[-1]

            if manifest["artifacts_sha256"] != previous[2][
                "artifacts_sha256"
            ] and not _same_silver_records(previous[1], source):
                raise ValueError("Silver records differ for the same Bronze content")
        else:
            unique.append(item)

    verified = unique

    identity: dict[str, Any] = {
        "gold_version": GOLD_VERSION,
        "silver_version": CONTRACT_VERSION,
        "sources": [
            {"sha256": d, "artifacts": m["artifacts_sha256"]} for d, _, m in verified
        ],
    }

    repeated_sources = {
        digest: count for digest, count in source_copies.items() if count > 1
    }

    if repeated_sources:
        identity["selected_source_copies"] = repeated_sources

    batch_id = hashlib.sha256(json.dumps(identity, sort_keys=True).encode()).hexdigest()
    destination = gold_root / f"{batch_id}-v{GOLD_VERSION}"
    bind(batch_id=batch_id)

    def publish(stage: Path) -> tuple[Path, str]:
        reused = destination.exists()
        if reused:
            counts = verify_gold(destination, batch_id)["counts"]
        else:
            counts = _prepare(
                verified, identity, batch_id, destination, stage, contract
            )
        bind(
            reused=reused,
            input_rows=counts["input"],
            quarantine_rows=counts["quarantine"],
            retained_rows=counts["retained"],
            excluded_exact_duplicates=counts["excluded_exact_duplicates"],
        )
        return destination, batch_id

    return run_recorded(
        gold_root,
        batch_id,
        f"Gold contract v{GOLD_VERSION}",
        publish,
        stage_prefix=BATCH_STAGE,
    )


def _lineage_record(
    seen: sqlite3.Connection,
    record: dict[str, Any],
    values: list[str],
    indices: list[int],
) -> dict[str, Any]:
    """Retain the first occurrence of a full row in canonical column order."""
    if len(values) != len(indices):
        raise ValueError("Accepted row has inconsistent field count")

    raw = json.dumps(
        [values[i] for i in indices], ensure_ascii=False, separators=(",", ":")
    )
    row_hash = hashlib.sha256(raw.encode("utf-8")).digest()
    source, ordinal = record["source_sha256"], record["source_row"]
    inserted = (
        seen.execute(
            "INSERT OR IGNORE INTO seen VALUES (?, ?, ?, ?)",
            (row_hash, raw, source, ordinal),
        ).rowcount
        == 1
    )

    if not inserted:
        source, ordinal = seen.execute(
            "SELECT source, row FROM seen WHERE hash=? AND raw=?", (row_hash, raw)
        ).fetchone()
    return dict(
        record,
        retained=inserted,
        retained_source_sha256=source,
        retained_source_row=ordinal,
    )


def _prepare(
    sources: list[tuple[str, Source, dict[str, Any]]],
    identity: dict[str, Any],
    batch_id: str,
    destination: Path,
    stage: Path,
    contract: GoldContract,
) -> dict[str, int]:
    counts: dict[str, int] = dict.fromkeys(COUNT_FIELDS, 0)
    header_set: set[str] | None = None
    source_counts: dict[str, dict[str, int]] = {}

    with staging_directory(stage):
        with ExitStack() as stack:
            writers = {
                name: stack.enter_context(pq.ParquetWriter(stage / name, schema))
                for name, schema in contract.artifacts.items()
            }

            seen = stack.enter_context(closing(sqlite3.connect(stage / "seen.sqlite3")))
            seen.execute(
                "CREATE TABLE seen (hash BLOB, raw TEXT, source TEXT, row INTEGER, PRIMARY KEY(hash, raw))"
            )
            buffers: dict[str, list[dict[str, Any]]] = {
                name: [] for name in contract.artifacts
            }

            def flush() -> None:
                for name, records in buffers.items():
                    if records:
                        writers[name].write_table(
                            pa.Table.from_pylist(
                                records, schema=contract.artifacts[name]
                            )
                        )
                        records.clear()

            for digest, source, manifest in sources:
                per_source = dict.fromkeys(counts, 0)
                good = iter(_rows(source.silver / "silver.parquet"))
                bad = iter(_rows(source.silver / "quarantine.parquet"))
                next_good, next_bad = next(good, None), next(bad, None)

                with source.bronze.open(encoding="utf-8-sig", newline="") as file:
                    reader = csv.reader(file, strict=True)
                    header = next(reader, None)

                    if header is None or len(set(header)) != len(header):
                        raise ValueError("Invalid Bronze header")

                    if header_set is None:
                        header_set = set(header)

                    elif set(header) != header_set:
                        raise ValueError("Bronze source schemas differ")

                    indices = sorted(range(len(header)), key=header.__getitem__)

                    for ordinal, values in enumerate(reader, start=1):
                        per_source["input"] += 1
                        good_match = (
                            next_good is not None and next_good["source_row"] == ordinal
                        )
                        bad_match = (
                            next_bad is not None and next_bad["source_row"] == ordinal
                        )

                        if good_match == bad_match:
                            raise ValueError(
                                "Silver and quarantine do not partition Bronze ordinals"
                            )

                        record = next_good if good_match else next_bad

                        if record is None or record["source_sha256"] != digest:
                            raise ValueError("Silver record provenance mismatch")

                        if bad_match:
                            buffers["quarantine.parquet"].append(record)
                            per_source["quarantine"] += 1
                            next_bad = next(bad, None)
                        else:
                            lineage = _lineage_record(seen, record, values, indices)
                            buffers["lineage.parquet"].append(lineage)
                            per_source["silver"] += 1
                            if lineage["retained"]:
                                buffers["facts.parquet"].append(record)
                                per_source["retained"] += 1
                            else:
                                per_source["excluded_exact_duplicates"] += 1
                            next_good = next(good, None)

                        if sum(map(len, buffers.values())) >= 10_000:
                            flush()
                            checkpoint(
                                counts["input"] + per_source["input"],
                                counts["quarantine"] + per_source["quarantine"],
                            )

                if next_good is not None or next_bad is not None:
                    raise ValueError("Silver contains records outside Bronze")

                if per_source["input"] != manifest["counts"]["input"]:
                    raise ValueError("Source row count does not match Silver manifest")

                if verify_bronze(source.bronze) != digest:
                    raise ValueError("Bronze changed during Gold preparation")

                checked = verify_silver(source.silver, digest)

                if checked["artifacts_sha256"] != manifest["artifacts_sha256"]:
                    raise ValueError("Silver artifacts changed during Gold preparation")
                source_counts[digest] = per_source

                for name, value in per_source.items():
                    counts[name] += value
                checkpoint(counts["input"], counts["quarantine"])
            flush()

        (stage / "seen.sqlite3").unlink()
        manifest = {
            "batch_id": batch_id,
            "gold_version": GOLD_VERSION,
            "identity": identity,
            "counts": counts,
            "source_counts": source_counts,
            "artifacts_sha256": {
                name: calculate_sha256(stage / name) for name in contract.artifacts
            },
        }
        (stage / "manifest.json").write_text(
            json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
        )
        verify_gold(stage, batch_id)
        publish_directory(stage, destination)
        return counts
