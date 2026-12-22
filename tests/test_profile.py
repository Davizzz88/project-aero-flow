import csv

import pytest

from aeroflow.validation.profile import FLIGHT_COLUMNS, profile_flights


def write_csv(path, rows, columns=FLIGHT_COLUMNS):
    with path.open("w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def test_profile_reconciles_flags_and_counts_blanks_across_chunks(tmp_path):
    path = tmp_path / "flights.csv"
    write_csv(
        path,
        [
            {"Cancelled": "0.00", "Diverted": "0", "Tail_Number": "N1"},
            {"Cancelled": "1", "Diverted": "0", "Tail_Number": " "},
            {"Cancelled": "0", "Diverted": "1", "Tail_Number": "N2"},
            {"Cancelled": "1", "Diverted": "1", "Tail_Number": "N3"},
            {"Cancelled": "unknown", "Diverted": "0", "Tail_Number": "N4"},
            {"Cancelled": "", "Diverted": "0", "Tail_Number": "N5"},
        ],
    )
    result = profile_flights(path, chunk_size=2)

    assert result.total_rows == 6
    assert result.status_counts == {
        "not_cancelled_not_diverted": 1,
        "cancelled": 1,
        "diverted": 1,
        "both_flagged": 1,
        "other_or_missing": 2,
    }
    assert sum(result.status_counts.values()) == result.total_rows
    assert result.missing_by_status["cancelled"]["Tail_Number"] == 1
    assert result.missing_by_status["other_or_missing"]["Cancelled"] == 1


def test_missing_and_duplicate_headers_are_explicit_errors(tmp_path):
    missing = tmp_path / "missing.csv"
    missing.write_text("Cancelled,Diverted\n0,0\n", encoding="utf-8")

    with pytest.raises(ValueError, match="missing required profile columns"):
        profile_flights(missing)
    duplicate = tmp_path / "duplicate.csv"
    duplicate.write_text("Cancelled,Cancelled\n0,0\n", encoding="utf-8")

    with pytest.raises(ValueError, match="duplicate column"):
        profile_flights(duplicate)


def test_header_only_profile_has_zero_counts(tmp_path):
    path = tmp_path / "empty.csv"
    write_csv(path, [])
    result = profile_flights(path)

    assert result.total_rows == 0
    assert sum(result.status_counts.values()) == 0
