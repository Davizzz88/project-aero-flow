import json

import pytest

from aeroflow.infrastructure.checksum import calculate_sha256
from aeroflow.ingestion import local


def test_input_named_metadata_does_not_share_the_published_metadata(tmp_path):
    source = tmp_path / "metadata.json"
    source.write_bytes(b'{"original": true}')
    target = tmp_path / "bronze"
    published = local.ingest_local(source, target, "synthetic")

    assert published.read_bytes() == source.read_bytes()
    assert published.stem == calculate_sha256(str(published))
    assert not published.samefile(published.with_suffix(".json"))
    assert local.ingest_local(source, target, "retry") == published


def test_ingest_is_idempotent_and_preserves_corrected_version(tmp_path):
    source = tmp_path / "flights.csv"
    source.write_bytes(b"original")
    target = tmp_path / "bronze"
    first = local.ingest_local(source, target, "BTS historical data")
    second = local.ingest_local(source, target, "BTS historical data")

    assert first == second
    assert len(list(target.glob("*.raw"))) == 1

    metadata = json.loads(first.with_suffix(".json").read_text(encoding="utf-8"))

    assert metadata["sha256"] == calculate_sha256(str(first))
    assert metadata["original_filename"] == "flights.csv"
    assert metadata["source_description"] == "BTS historical data"
    assert metadata["size_bytes"] == len(b"original")

    source.write_bytes(b"corrected")
    corrected = local.ingest_local(source, target, "BTS historical data")

    assert corrected != first
    assert first.read_bytes() == b"original"
    assert corrected.read_bytes() == b"corrected"


def test_retry_recovers_missing_metadata(tmp_path, monkeypatch):
    source = tmp_path / "flights.csv"
    source.write_bytes(b"data")
    target = tmp_path / "bronze"
    real_link = local.os.link

    def fail_metadata(src, dst):
        if str(dst).endswith(".json"):
            raise OSError("simulated metadata failure")
        return real_link(src, dst)

    with monkeypatch.context() as patch:
        patch.setattr(local.os, "link", fail_metadata)

        with pytest.raises(OSError, match="simulated metadata failure"):
            local.ingest_local(source, target, "BTS")

    assert len(list(target.glob("*.raw"))) == 1
    assert not list(target.glob("*.json"))

    result = local.ingest_local(source, target, "BTS")

    assert result.with_suffix(".json").exists()


def test_corrupted_existing_object_is_rejected(tmp_path):
    source = tmp_path / "flights.csv"
    source.write_bytes(b"data")
    target = tmp_path / "bronze"
    result = local.ingest_local(source, target, "BTS")
    result.write_bytes(b"corrupted")

    with pytest.raises(ValueError, match="checksum"):
        local.ingest_local(source, target, "BTS")


def test_missing_source_never_publishes_object(tmp_path):
    target = tmp_path / "bronze"

    with pytest.raises(FileNotFoundError):
        local.ingest_local(tmp_path / "missing.csv", target, "BTS")

    assert not list(target.glob("*.raw"))
    assert not list(target.glob("*.json"))


def test_copy_integrity_failure_does_not_publish(tmp_path, monkeypatch):
    source = tmp_path / "flights.csv"
    source.write_bytes(b"original")
    target = tmp_path / "bronze"
    real_copy = local.copy_to_bronze

    def corrupt_copy(source_path, bronze_dir):
        result = real_copy(source_path, bronze_dir)
        result.write_bytes(b"corrupted")

        return result

    monkeypatch.setattr(local, "copy_to_bronze", corrupt_copy)

    with pytest.raises(ValueError, match="integrity"):
        local.ingest_local(source, target, "BTS")

    assert not list(target.glob("*.raw"))
    assert not list(target.glob("*.json"))


def test_inconsistent_metadata_is_rejected(tmp_path):
    source = tmp_path / "flights.csv"
    source.write_bytes(b"data")
    target = tmp_path / "bronze"
    result = local.ingest_local(source, target, "BTS")
    metadata_path = result.with_suffix(".json")
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    metadata["size_bytes"] = 0
    metadata_path.write_text(json.dumps(metadata), encoding="utf-8")

    with pytest.raises(ValueError, match="metadata"):
        local.ingest_local(source, target, "BTS")


def test_changed_source_is_rejected(tmp_path, monkeypatch):
    source = tmp_path / "flights.csv"
    source.write_bytes(b"original")
    target = tmp_path / "bronze"
    real_copy = local.copy_to_bronze

    def change_source_after_copy(source_path, bronze_dir):
        result = real_copy(source_path, bronze_dir)
        source_path.write_bytes(b"changed content")

        return result

    monkeypatch.setattr(local, "copy_to_bronze", change_source_after_copy)

    with pytest.raises(ValueError, match="changed"):
        local.ingest_local(source, target, "BTS")

    assert not list(target.glob("*.raw"))


def test_metadata_size_must_be_an_integer_even_for_a_one_byte_object(tmp_path):
    source = tmp_path / "input.csv"
    source.write_bytes(b"x")
    target = tmp_path / "bronze"
    path = local.ingest_local(source, target, "test").with_suffix(".json")
    metadata = json.loads(path.read_text(encoding="utf-8"))
    metadata["size_bytes"] = True
    path.write_text(json.dumps(metadata), encoding="utf-8")
    with pytest.raises(ValueError, match="metadata"):
        local.ingest_local(source, target, "retry")
