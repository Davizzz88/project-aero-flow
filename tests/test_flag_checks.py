import pandas as pd
import pytest
from pandas.testing import assert_frame_equal

from aeroflow.validation.flag_checks import assess_operation_flags


def test_assessment_preserves_rows_and_distinguishes_missing_unrecognized_and_both():
    records = pd.DataFrame(
        {
            "Cancelled": ["1.00", "", "2", "1", "0"],
            "Diverted": ["0", "1", "0", "1", "bad"],
            "Tail_Number": ["", "N1", "N2", "N3", "N4"],
        },
        index=[10, 11, 12, 13, 14],
    )
    original = records.copy(deep=True)
    result = assess_operation_flags(records)
    assert_frame_equal(records, original)
    preserved = result[records.columns]
    assert isinstance(preserved, pd.DataFrame)
    assert_frame_equal(preserved, original)

    assert result.index.tolist() == records.index.tolist()
    assert result["cancelled_flag_issue"].tolist() == [
        "none",
        "missing",
        "unrecognized",
        "none",
        "none",
    ]
    assert result["diverted_flag_issue"].tolist() == [
        "none",
        "none",
        "none",
        "none",
        "unrecognized",
    ]
    assert result.loc[10, "operation_flag_group"] == "cancelled"
    assert result.loc[10, "Tail_Number"] == ""
    assert result.loc[13, "operation_flag_group"] == "both_flagged"


def test_assessment_rejects_missing_and_conflicting_columns():
    with pytest.raises(ValueError, match="Missing required"):
        assess_operation_flags(pd.DataFrame({"Cancelled": ["0"]}))

    with pytest.raises(ValueError, match="already contains"):
        assess_operation_flags(
            pd.DataFrame(
                {
                    "Cancelled": ["0"],
                    "Diverted": ["0"],
                    "operation_flag_group": ["existing"],
                }
            )
        )


def test_assessment_reports_missing_and_unrecognized_flags():
    records = pd.DataFrame(
        {
            "Cancelled": [""],
            "Diverted": ["2"],
        }
    )

    result = assess_operation_flags(records)

    assert result.loc[0, "cancelled_flag_issue"] == "missing"
    assert result.loc[0, "diverted_flag_issue"] == "unrecognized"
    assert result.loc[0, "operation_flag_group"] == "other_or_missing"

    assert len(result) == 1
    assert result.loc[0, "Cancelled"] == ""
    assert result.loc[0, "Diverted"] == "2"


def test_precision_near_one_is_unrecognized():
    records = pd.DataFrame({"Cancelled": ["1.00000000000000001"], "Diverted": ["0"]})
    result = assess_operation_flags(records)

    assert result.loc[0, "cancelled_flag_issue"] == "unrecognized"
    assert result.loc[0, "operation_flag_group"] == "other_or_missing"
