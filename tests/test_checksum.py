import hashlib

import pytest

from aeroflow.infrastructure.checksum import calculate_sha256


def test_calculate_sha256_for_known_content(tmp_path):
    sample = tmp_path / "sample.txt"
    sample.write_bytes(b"abc")
    result = calculate_sha256(str(sample))
    expected = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"

    assert result == expected


def test_calculate_sha256_for_multiple_blocks(tmp_path):
    large_sample = tmp_path / "large_sample.bin"
    content = b"a" * (1024 * 1024 + 1)
    large_sample.write_bytes(content)
    result = calculate_sha256(str(large_sample))
    expected = hashlib.sha256(content).hexdigest()

    assert result == expected


def test_calculate_sha256_for_missing_file(tmp_path):
    missing_file = tmp_path / "missing.txt"

    with pytest.raises(FileNotFoundError):
        calculate_sha256(str(missing_file))


def test_calculate_sha256_for_empty_file(tmp_path):
    empty = tmp_path / "empty.txt"
    empty.write_bytes(b"")
    result = calculate_sha256(str(empty))
    expected = hashlib.sha256(b"").hexdigest()

    assert result == expected


def test_calculate_sha256_preserves_file_content(tmp_path):
    content_sample = tmp_path / "content_sample.txt"
    content_sample.write_bytes(b"abc")
    before = content_sample.read_bytes()
    calculate_sha256(str(content_sample))
    after = content_sample.read_bytes()

    assert before == after
