import ntpath
import stat
import tempfile
from pathlib import Path, PurePosixPath, PureWindowsPath
from zipfile import BadZipFile, ZipFile

from aeroflow.ingestion.bronze import copy_to_bronze


def extract_csv(
    archive: Path, member: str, destination_dir: Path, max_bytes: int
) -> Path:
    """Extract one named CSV to a flat directory, refusing oversized files."""
    if max_bytes <= 0:
        raise ValueError("max_bytes must be positive")
    posix = PurePosixPath(member)
    windows = PureWindowsPath(member)

    if (
        posix.is_absolute()
        or windows.is_absolute()
        or windows.drive
        or ".." in posix.parts
        or ".." in windows.parts
        or "\\" in member
        or ":" in posix.name
        or ntpath.isreserved(posix.name)
        or posix.suffix.lower() != ".csv"
    ):
        raise ValueError("Unsafe or non-CSV archive member")

    with ZipFile(archive) as zipped:
        entries = [entry for entry in zipped.infolist() if entry.filename == member]

        if len(entries) != 1:
            raise ValueError("Archive member must exist exactly once")
        info = entries[0]

        file_type = stat.S_IFMT(info.external_attr >> 16)

        if info.is_dir() or file_type not in (0, stat.S_IFREG):
            raise ValueError("Archive member must be a regular file")

        if info.file_size > max_bytes:
            raise ValueError("Archive member exceeds size limit")
        destination_dir.mkdir(parents=True, exist_ok=True)

        with tempfile.TemporaryDirectory(
            prefix=".extract-", dir=destination_dir
        ) as stage:
            staged = Path(stage) / posix.name
            total = 0

            with zipped.open(info) as source, staged.open("xb") as target:
                while chunk := source.read(min(1024 * 1024, max_bytes + 1 - total)):
                    total += len(chunk)

                    if total > max_bytes:
                        raise ValueError("Archive member exceeds size limit")

                    target.write(chunk)

            if total != info.file_size:
                raise BadZipFile("Extracted size does not match archive metadata")

            return copy_to_bronze(staged, destination_dir)
