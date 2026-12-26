import sqlite3
from contextlib import closing
from dataclasses import replace
from datetime import date
from io import BytesIO

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from aeroflow.gold import dedup


def evidence(tmp_path, *, day=date(2025, 1, 1), duplicate=False):
    path = tmp_path / "silver.parquet"
    pq.write_table(
        pa.table(
            {
                "FlightDate": pa.array([day], type=pa.date32()),
                "is_exact_duplicate": pa.array([duplicate], type=pa.bool_()),
                "source_sha256": ["A"],
            }
        ),
        path,
    )
    return dedup.SilverEvidence(path, "A", 1, 0)


def test_direct_path_never_creates_scratch_files(tmp_path):
    source = evidence(tmp_path)
    stage = tmp_path / "stage"
    stage.mkdir()
    with dedup.batch_index(stage, [source]) as index:
        assert index is None
        assert not list(stage.iterdir())


@pytest.mark.parametrize("fields", [{"day": None}, {"duplicate": None}])
def test_incomplete_signals_require_exact_lookup(tmp_path, fields):
    source = evidence(tmp_path, **fields)
    assert dedup.check_coverage([source]).decision == "incomplete"
    with dedup.batch_index(tmp_path, [source]) as index:
        assert isinstance(index, dedup.CompactIndex)
        assert (tmp_path / "seen.sqlite3").exists()
        assert (tmp_path / "rows.bin").exists()
    assert list(tmp_path.iterdir()) == [source.path]


def test_manifest_alone_can_require_lookup_but_invalid_provenance_fails(tmp_path):
    source = evidence(tmp_path)
    alert = replace(source, duplicates=1)
    assert dedup.check_coverage([alert]).decision == "internal_duplicate"
    with pytest.raises(ValueError, match="provenance"):
        dedup.check_coverage([replace(alert, digest="B")])


def test_compact_index_confirms_each_candidate_and_preserves_first_source():
    with closing(sqlite3.connect(":memory:")) as db, BytesIO() as payload:
        index = dedup.CompactIndex(db, payload)
        key = b"same key for different rows"
        first, second, third = '["café"]'.encode(), b'["cafe"]', b'["cafe "]'
        assert index.find_or_add(key, first, "A", 1) is None
        assert index.find_or_add(key, second, "A", 2) is None
        assert index.find_or_add(key, first, "B", 3) == ("A", 1)
        assert index.find_or_add(b"other", third, "B", 4) is None
        assert index.find_or_add(key, second, "B", 5) == ("A", 2)
        assert payload.getvalue() == first + second + third


def test_compact_index_rejects_truncated_candidate():
    with closing(sqlite3.connect(":memory:")) as db, BytesIO() as payload:
        index = dedup.CompactIndex(db, payload)
        index.find_or_add(b"key", b'["a"]', "A", 1)
        payload.truncate(2)
        with pytest.raises(ValueError, match="Truncated"):
            index.find_or_add(b"key", b'["a"]', "B", 1)


def test_short_write_never_registers_a_partial_row():
    class ShortWriter(BytesIO):
        def write(self, raw):
            return super().write(raw[:-1])

    with closing(sqlite3.connect(":memory:")) as db, ShortWriter() as payload:
        index = dedup.CompactIndex(db, payload)
        with pytest.raises(OSError, match="Incomplete compact index write"):
            index.find_or_add(b"key", b'["a"]', "A", 1)
        assert db.execute("SELECT count(*) FROM seen").fetchone() == (0,)
