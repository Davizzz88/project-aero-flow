from zipfile import ZIP_DEFLATED, BadZipFile, ZipFile, ZipInfo

import pytest

from aeroflow.ingestion.archives import extract_csv


def test_extract_csv_preserves_content_and_archive(tmp_path):
    archive = tmp_path / "source.zip"

    with ZipFile(archive, "w", ZIP_DEFLATED) as zipped:
        zipped.writestr("folder/flights.csv", b"flight\nAB123\n")

    before = archive.read_bytes()
    result = extract_csv(archive, "folder/flights.csv", tmp_path / "output", 100)

    assert result.name == "flights.csv"
    assert result.read_bytes() == b"flight\nAB123\n"
    assert archive.read_bytes() == before


@pytest.mark.parametrize(
    "member",
    [
        "../escape.csv",
        "/absolute.csv",
        "C:/escape.csv",
        "dir\\escape.csv",
        "folder/C:flights.csv",
        "folder/NUL.csv",
        "file:stream.csv",
    ],
)
def test_rejects_unsafe_paths(tmp_path, member):
    with pytest.raises(ValueError, match="Unsafe"):
        extract_csv(tmp_path / "archive.zip", member, tmp_path / "output", 100)


def test_rejects_oversized_and_corrupt_archives(tmp_path):
    archive = tmp_path / "source.zip"

    with ZipFile(archive, "w") as zipped:
        zipped.writestr("flights.csv", b"12345")

    with pytest.raises(ValueError, match="size"):
        extract_csv(archive, "flights.csv", tmp_path / "output", 4)
    archive.write_bytes(b"invalid zip")

    with pytest.raises(BadZipFile):
        extract_csv(archive, "flights.csv", tmp_path / "output", 100)


def test_extract_refuses_to_overwrite_existing_file(tmp_path):
    archive = tmp_path / "source.zip"

    with ZipFile(archive, "w") as zipped:
        zipped.writestr("flights.csv", b"new")

    output = tmp_path / "output"
    output.mkdir()
    existing = output / "flights.csv"
    existing.write_bytes(b"original")

    with pytest.raises(FileExistsError):
        extract_csv(archive, "flights.csv", output, 100)

    assert existing.read_bytes() == b"original"


def test_missing_member_does_not_create_csv(tmp_path):
    archive = tmp_path / "other.zip"

    with ZipFile(archive, "w") as zipped:
        zipped.writestr("other.csv", b"new")

    output = tmp_path / "output"
    output.mkdir()

    with pytest.raises(ValueError):
        extract_csv(archive, "flights.csv", output, 100)

    existing = output / "flights.csv"

    assert not existing.exists()


def test_duplicate_member_names_are_ambiguous(tmp_path):
    archive = tmp_path / "archive.zip"

    with ZipFile(archive, "w") as zipped:
        zipped.writestr("flights.csv", b"abc")
        with pytest.warns(UserWarning, match="Duplicate name"):
            zipped.writestr("flights.csv", b"def")

    output = tmp_path / "output"
    output.mkdir()

    with pytest.raises(ValueError):
        extract_csv(archive, "flights.csv", output, 100)

    existing = output / "flights.csv"

    assert not existing.exists()


@pytest.mark.parametrize("mode", [0o120777, 0o010600])
def test_rejects_non_regular_archive_entry(tmp_path, mode):
    archive = tmp_path / "archive.zip"
    entry = ZipInfo("flights.csv")
    entry.create_system = 3
    entry.external_attr = mode << 16

    with ZipFile(archive, "w") as zipped:
        zipped.writestr(entry, b"other")

    with pytest.raises(ValueError, match="regular file"):
        extract_csv(archive, entry.filename, tmp_path / "output", 100)

    assert not (tmp_path / "output").exists()
