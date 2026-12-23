import csv
import hashlib
import json
import sqlite3
from collections.abc import Iterator
from contextlib import ExitStack, closing
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from aeroflow.contract_versions import CURRENT_SILVER_VERSION as CONTRACT_VERSION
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
from aeroflow.validation.profile import FLIGHT_COLUMNS
from aeroflow.validation.silver_schema import (
    QUARANTINE_SCHEMA,
    SILVER_SCHEMA,
    quarantine_row,
    validate_row,
)


def verify_silver(destination: Path, digest: str) -> dict[str, Any]:
    """Check the published Silver artifacts and return the manifest used to verify them."""
    if (
        destination.is_symlink()
        or destination.is_junction()
        or not destination.is_dir()
    ):
        raise ValueError("Unsafe existing Silver destination")
    manifest_path = destination / "manifest.json"
    manifest: dict[str, Any] = json.loads(manifest_path.read_text(encoding="utf-8"))

    if (
        manifest.get("source_sha256") != digest
        or manifest.get("contract_version") != CONTRACT_VERSION
        or manifest.get("selected_columns") != list(FLIGHT_COLUMNS)
    ):
        raise ValueError("Existing Silver manifest does not match input")
    counts = manifest["counts"]
    required_counts = (
        "input",
        "silver",
        "quarantine",
        "exact_duplicate_rows",
        "candidate_key_eligible",
        "candidate_key_repeated_rows",
    )

    if any(
        type(counts.get(name)) is not int or counts[name] < 0
        for name in required_counts
    ):
        raise ValueError("Existing Silver counts are invalid")

    if (
        counts["input"] != counts["silver"] + counts["quarantine"]
        or counts["exact_duplicate_rows"] > counts["input"]
        or not counts["silver"] <= counts["candidate_key_eligible"] <= counts["input"]
        or counts["candidate_key_repeated_rows"] > counts["candidate_key_eligible"]
    ):
        raise ValueError("Existing Silver counts do not reconcile")

    for filename, schema, key in (
        ("silver.parquet", SILVER_SCHEMA, "silver"),
        ("quarantine.parquet", QUARANTINE_SCHEMA, "quarantine"),
    ):
        path = destination / filename

        if (
            path.is_symlink()
            or calculate_sha256(path) != manifest["artifacts_sha256"][filename]
        ):
            raise ValueError(f"Existing Silver artifact checksum mismatch: {filename}")
        parquet = pq.ParquetFile(path)

        if (
            not parquet.schema_arrow.equals(schema, check_metadata=False)
            or parquet.metadata.num_rows != counts[key]
        ):
            raise ValueError(
                f"Existing Silver artifact schema or count mismatch: {filename}"
            )
    return manifest


@stage("silver")
def build_silver(source: Path, silver_root: Path, *, batch_size: int = 10_000) -> Path:
    """Validate one verified Bronze CSV and atomically publish a Silver batch.

    Rows are never dropped: accepted rows and quarantined rows reconcile to all
    CSV records. Exact duplicates are marked, not removed. Identical input and
    contract reuse an already verified batch. Publication requires same-filesystem
    directory rename and the local filesystem lock used by Bronze.
    """

    if batch_size <= 0:
        raise ValueError("batch_size must be positive")

    digest = verify_bronze(source)
    bind(file_id=digest)
    destination = silver_root / f"{digest}-v{CONTRACT_VERSION}"

    def publish(stage: Path) -> tuple[Path, str]:
        reused = destination.exists()
        if reused:
            counts = verify_silver(destination, digest)["counts"]
        else:
            counts = _build_batch(source, destination, digest, stage, batch_size)
        bind(
            reused=reused,
            input_rows=counts["input"],
            accepted_rows=counts["silver"],
            quarantine_rows=counts["quarantine"],
        )
        return destination, digest

    return run_recorded(
        silver_root,
        source.name,
        f"Silver contract v{CONTRACT_VERSION}",
        publish,
        stage_prefix=BATCH_STAGE,
    )


def _candidate_key(record: dict[str, Any]) -> str | None:
    fields = [
        record["FlightDate"],
        record["Reporting_Airline"],
        record["Flight_Number_Reporting_Airline"],
        record["Origin"],
        record["Dest"],
        record["CRSDepTime_minutes"],
    ]

    if None in fields:
        return None

    fields[0] = fields[0].isoformat()
    encoded = json.dumps(fields, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def read_flight_header(reader: Iterator[list[str]]) -> list[str]:
    header = next(reader, None)

    if header is None:
        raise ValueError("CSV has no header")

    if len(set(header)) != len(header):
        raise ValueError("CSV contains duplicate column names")

    missing = sorted(set(FLIGHT_COLUMNS) - set(header))

    if missing:
        raise ValueError(f"CSV missing required columns: {', '.join(missing)}")

    return header


def _build_batch(
    source: Path,
    destination: Path,
    digest: str,
    stage: Path,
    batch_size: int,
) -> dict[str, int]:
    with staging_directory(stage):
        counts = {
            "input": 0,
            "silver": 0,
            "quarantine": 0,
            "exact_duplicate_rows": 0,
            "candidate_key_eligible": 0,
            "candidate_key_repeated_rows": 0,
        }

        with ExitStack() as stack:
            file = stack.enter_context(source.open(encoding="utf-8-sig", newline=""))
            reader = csv.reader(file, strict=True)
            header = read_flight_header(reader)

            silver = stack.enter_context(
                pq.ParquetWriter(stage / "silver.parquet", SILVER_SCHEMA)
            )
            quarantine = stack.enter_context(
                pq.ParquetWriter(stage / "quarantine.parquet", QUARANTINE_SCHEMA)
            )
            seen = stack.enter_context(
                closing(sqlite3.connect(stage / "duplicates.sqlite3"))
            )
            seen.execute("CREATE TABLE seen (digest BLOB PRIMARY KEY)")
            seen.execute("CREATE TABLE candidate_keys (digest TEXT PRIMARY KEY)")
            good: list[dict[str, Any]] = []
            bad: list[dict[str, Any]] = []

            def flush() -> None:
                if good:
                    silver.write_table(pa.Table.from_pylist(good, schema=SILVER_SCHEMA))
                    good.clear()

                if bad:
                    quarantine.write_table(
                        pa.Table.from_pylist(bad, schema=QUARANTINE_SCHEMA)
                    )
                    bad.clear()
                checkpoint(counts["input"], counts["quarantine"])

            for row_number, values in enumerate(reader, start=1):
                counts["input"] += 1
                raw_json = json.dumps(values, ensure_ascii=False, separators=(",", ":"))
                row_hash = hashlib.sha256(raw_json.encode("utf-8")).digest()
                duplicate = (
                    seen.execute(
                        "INSERT OR IGNORE INTO seen VALUES (?)", (row_hash,)
                    ).rowcount
                    == 0
                )

                counts["exact_duplicate_rows"] += int(duplicate)

                candidate_key = None
                if len(values) != len(header):
                    reasons = ["row:column_count_mismatch"]
                    record = quarantine_row(
                        {"header": header, "values": values},
                        row_number,
                        digest,
                        reasons,
                    )
                else:
                    raw = dict(zip(header, values, strict=True))
                    normalized, reasons = validate_row(raw, row_number, digest)
                    # A quarantined row may still have a complete candidate key.
                    candidate_key = _candidate_key(normalized)
                    record = (
                        quarantine_row(raw, row_number, digest, reasons)
                        if reasons
                        else normalized
                    )

                repeated_key = None

                if candidate_key is not None:
                    repeated_key = (
                        seen.execute(
                            "INSERT OR IGNORE INTO candidate_keys VALUES (?)",
                            (candidate_key,),
                        ).rowcount
                        == 0
                    )
                    counts["candidate_key_eligible"] += 1
                    counts["candidate_key_repeated_rows"] += int(repeated_key)

                record.update(
                    is_exact_duplicate=duplicate,
                    candidate_flight_key=candidate_key,
                    is_candidate_key_repeated=repeated_key,
                )

                if reasons:
                    bad.append(record)
                    counts["quarantine"] += 1
                else:
                    good.append(record)
                    counts["silver"] += 1

                if len(good) + len(bad) >= batch_size:
                    flush()
            flush()
        (stage / "duplicates.sqlite3").unlink()

        if counts["input"] != counts["silver"] + counts["quarantine"]:
            raise RuntimeError("Record counts do not reconcile")

        if calculate_sha256(source) != digest:
            raise ValueError("Bronze object changed during Silver processing")

        manifest = {
            "contract_version": CONTRACT_VERSION,
            "source_sha256": digest,
            "created_at_utc": datetime.now(UTC).isoformat(),
            "counts": counts,
            "selected_columns": list(FLIGHT_COLUMNS),
            "artifacts_sha256": {
                name: calculate_sha256(stage / name)
                for name in ("silver.parquet", "quarantine.parquet")
            },
        }
        (stage / "manifest.json").write_text(
            json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
        )
        verify_silver(stage, digest)
        publish_directory(stage, destination)
        return counts
