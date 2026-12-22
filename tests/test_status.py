import pandas as pd
import pytest

from aeroflow.validation.status import classify_status_flags


def test_classification_retains_ambiguous_and_unrecognized_flags():
    cancelled = pd.Series(["0.00", "1", "0", "1", "", "2", "invalid"], dtype="string")
    diverted = pd.Series(["0", "0", "1", "1", "0", "0", "1"], dtype="string")
    result = classify_status_flags(cancelled, diverted)
    assert result.tolist() == [
        "not_cancelled_not_diverted",
        "cancelled",
        "diverted",
        "both_flagged",
        "other_or_missing",
        "other_or_missing",
        "other_or_missing",
    ]
    assert len(result) == len(cancelled)


def test_mismatched_indexes_are_rejected():
    with pytest.raises(ValueError, match="matching indexes"):
        classify_status_flags(pd.Series(["0"], index=[1]), pd.Series(["0"], index=[2]))


def test_values_near_one_are_not_rounded_to_valid_flags():
    result = classify_status_flags(
        pd.Series(["1.00000000000000001", "1.00"], dtype="string"),
        pd.Series(["0", "0"], dtype="string"),
    )

    assert result.tolist() == ["other_or_missing", "cancelled"]
