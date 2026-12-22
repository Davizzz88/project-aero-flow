import json
import os
import re
import shutil
import tempfile
from pathlib import Path

from aeroflow.infrastructure.checksum import calculate_sha256


def copy_to_bronze(source_path: Path, bronze_dir: Path) -> Path:
    """Copy a local file to Bronze without exposing a partial destination.

    The destination filesystem must support hard links. Existing files are
    never replaced; I/O and publication errors are propagated to the caller.
    """
    with source_path.open("rb") as source:
        bronze_dir.mkdir(parents=True, exist_ok=True)
        destination = bronze_dir / source_path.name
        temporary_path = None

        try:
            with tempfile.NamedTemporaryFile(
                dir=bronze_dir, prefix=".ingest-", delete=False
            ) as temporary:
                temporary_path = Path(temporary.name)
                shutil.copyfileobj(source, temporary, length=1024 * 1024)
            os.link(temporary_path, destination)

            return destination

        finally:
            if temporary_path is not None:
                temporary_path.unlink(missing_ok=True)


def verify_metadata(source: Path, digest: str) -> None:
    """Validate the object identity shared by publication, retries and batch readers."""
    path = source.with_suffix(".json")
    if path.is_symlink():
        raise ValueError("Unsafe Bronze metadata path")
    metadata = json.loads(path.read_text(encoding="utf-8"))
    if (
        not isinstance(metadata, dict)
        or metadata.get("sha256") != digest
        or metadata.get("object_filename") != source.name
        or type(metadata.get("size_bytes")) is not int
        or metadata["size_bytes"] != source.stat().st_size
    ):
        raise ValueError("Bronze metadata does not match object")


def verify_bronze(source: Path) -> str:
    """Verify the object and adjacent metadata before use and return the source digest."""
    if (
        source.is_symlink()
        or not source.is_file()
        or not re.fullmatch(r"[0-9a-f]{64}\.raw", source.name)
    ):
        raise ValueError("Expected a content-addressed Bronze .raw file")
    digest = source.stem
    verify_metadata(source, digest)

    if calculate_sha256(source) != digest:
        raise ValueError("Bronze checksum mismatch")

    return digest
