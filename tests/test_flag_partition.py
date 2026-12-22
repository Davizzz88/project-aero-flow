import pandas as pd
from pandas.testing import assert_frame_equal

from aeroflow.validation.flag_partition import partition_by_flags


def test_flag_partition_reconciles_rows_and_retains_reasons():
    records = pd.DataFrame(
        {
            "id": [
                "normal",
                "cancelled_without_tail",
                "two_issues",
                "review",
                "diverted",
            ],
            "Cancelled": ["0", "1", "", "1", "0"],
            "Diverted": ["0", "0", "2", "1", "1"],
            "Tail_Number": ["N1", "", "N3", "N4", "N5"],
        }
    )
    original = records.copy(deep=True)
    result = partition_by_flags(records)
    assert_frame_equal(records, original)

    assert result.flags_accepted["id"].tolist() == [
        "normal",
        "cancelled_without_tail",
        "diverted",
    ]
    assert result.quarantine["id"].tolist() == ["two_issues"]
    assert result.review["id"].tolist() == ["review"]

    quarantined = result.quarantine.iloc[0]

    assert quarantined["cancelled_flag_issue"] == "missing"
    assert quarantined["diverted_flag_issue"] == "unrecognized"
    assert quarantined["Cancelled"] == "" and quarantined["Diverted"] == "2"
    assert sum(
        len(part) for part in (result.flags_accepted, result.quarantine, result.review)
    ) == len(records)


def test_empty_input_yields_empty_partitions():
    result = partition_by_flags(pd.DataFrame({"Cancelled": [], "Diverted": []}))

    assert all(
        part.empty for part in (result.flags_accepted, result.quarantine, result.review)
    )
