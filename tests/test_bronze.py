import pytest

from aeroflow.ingestion import bronze
from aeroflow.ingestion.bronze import copy_to_bronze


def test_copy_to_bronze_preserves_file_content(tmp_path):
    source = tmp_path / "flights.csv"
    source.write_bytes(b"flight,delay\nAB123,8\n")
    bronze_dir = tmp_path / "bronze"
    result = copy_to_bronze(source, bronze_dir)

    assert result == bronze_dir / "flights.csv"
    assert result.read_bytes() == source.read_bytes()


def test_copy_to_bronze_does_not_overwrite_existing_file(tmp_path):
    source = tmp_path / "flights.csv"
    source.write_bytes(b"new")
    bronze_dir = tmp_path / "bronze"
    bronze_dir.mkdir()
    existing_file = bronze_dir / "flights.csv"
    existing_file.write_bytes(b"original")

    with pytest.raises(FileExistsError):
        copy_to_bronze(source, bronze_dir)

    assert existing_file.read_bytes() == b"original"


def test_copy_to_bronze_rejects_missing_source(tmp_path):
    source = tmp_path / "missing.csv"
    bronze_dir = tmp_path / "bronze"

    with pytest.raises(FileNotFoundError):
        copy_to_bronze(source, bronze_dir)

    assert not (bronze_dir / "missing.csv").exists()


def test_copy_to_bronze_removes_temporary_file_on_copy_failure(tmp_path, monkeypatch):
    source = tmp_path / "flights.csv"
    source.write_bytes(b"source data")
    bronze_dir = tmp_path / "bronze"

    def fail_during_copy(source_file, destination_file, length):
        destination_file.write(b"partial")
        raise OSError("simulated copy failure")

    monkeypatch.setattr(bronze.shutil, "copyfileobj", fail_during_copy)

    with pytest.raises(OSError, match="simulated copy failure"):
        copy_to_bronze(source, bronze_dir)

    assert list(bronze_dir.iterdir()) == []


def test_copy_to_bronze_removes_temporary_file_on_conflict(tmp_path):
    source = tmp_path / "flights.csv"
    source.write_bytes(b"new")
    bronze_dir = tmp_path / "bronze"
    bronze_dir.mkdir()
    (bronze_dir / source.name).write_bytes(b"original")

    with pytest.raises(FileExistsError):
        copy_to_bronze(source, bronze_dir)

    assert sorted(path.name for path in bronze_dir.iterdir()) == [source.name]


def test_copy_to_bronze_cleans_up_when_publication_fails(tmp_path, monkeypatch):
    source = tmp_path / "flights.csv"
    source.write_bytes(b"data")
    bronze_dir = tmp_path / "bronze"

    def fail_to_link(source_name, destination_name):
        raise OSError("hard links unavailable")

    monkeypatch.setattr(bronze.os, "link", fail_to_link)

    with pytest.raises(OSError, match="hard links unavailable"):
        copy_to_bronze(source, bronze_dir)

    assert list(bronze_dir.iterdir()) == []
