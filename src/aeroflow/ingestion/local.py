import json
import os
from datetime import UTC, datetime
from pathlib import Path

from aeroflow.infrastructure.checksum import calculate_sha256
from aeroflow.infrastructure.observability import bind
from aeroflow.infrastructure.operations import stage
from aeroflow.infrastructure.runs import BRONZE_STAGE, run_recorded, staging_directory
from aeroflow.ingestion.bronze import copy_to_bronze, verify_metadata


@stage("bronze")
def ingest_local(source: Path, bronze_dir: Path, source_description: str) -> Path:
    """Record each run, recover interrupted stages and ingest a local file.

    Concurrent runs against the same Bronze directory are rejected.
    """

    def publish(stage: Path) -> tuple[Path, str]:
        result = _ingest_local(source, bronze_dir, source_description, stage)
        return result, result.stem

    return run_recorded(
        bronze_dir, source.name, source_description, publish, stage_prefix=BRONZE_STAGE
    )


def _ingest_local(
    source: Path, bronze_dir: Path, source_description: str, stage: Path
) -> Path:
    if not source_description.strip():
        raise ValueError("source_description must not be empty")

    before = source.stat()
    original_digest = calculate_sha256(source)

    with staging_directory(stage):
        staged = copy_to_bronze(source, stage / "payload")
        digest = calculate_sha256(staged)
        after = source.stat()

        if (
            digest != original_digest
            or before.st_size != after.st_size
            or before.st_mtime_ns != after.st_mtime_ns
        ):
            raise ValueError(
                "Source changed during ingestion or copy integrity check failed"
            )
        destination = bronze_dir / f"{digest}.raw"
        metadata_path = bronze_dir / f"{digest}.json"
        bind(file_id=digest, input_bytes=before.st_size)

        reused = False
        try:
            os.link(staged, destination)
        except FileExistsError:
            if (
                destination.is_symlink()
                or not destination.is_file()
                or calculate_sha256(destination) != digest
            ):
                raise ValueError("Existing Bronze object does not match its checksum")
            reused = True

        metadata = {
            "sha256": digest,
            "size_bytes": staged.stat().st_size,
            "original_filename": source.name,
            "source_description": source_description,
            "ingested_at_utc": datetime.now(UTC).isoformat(),
            "object_filename": destination.name,
        }
        staged_metadata = stage / "metadata.json"
        with staged_metadata.open("x", encoding="utf-8") as file:
            json.dump(metadata, file, indent=2)
            file.write("\n")

        try:
            os.link(staged_metadata, metadata_path)
            if reused:
                bind(metadata_recovered=True)
        except FileExistsError:
            verify_metadata(destination, digest)

        bind(reused=reused)
        return destination
