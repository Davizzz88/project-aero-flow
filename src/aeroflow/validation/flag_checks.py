from typing import cast

import pandas as pd

from aeroflow.validation.status import classify_status_flags, parse_operation_flag

OUTPUT_COLUMNS = ("operation_flag_group", "cancelled_flag_issue", "diverted_flag_issue")


def _flag_issues(values: pd.Series) -> pd.Series:
    issues = [parse_operation_flag(value)[1] for value in values.astype("string")]
    return pd.Series(issues, index=values.index, dtype="string")


def assess_operation_flags(records: pd.DataFrame) -> pd.DataFrame:
    """Append flag observations while preserving every source row and value.

    Issue labels apply only to the two indicators; they do not assert that the
    entire record is valid. Both flags set remains a group for investigation.
    """
    if not records.columns.is_unique:
        raise ValueError("Input has duplicate column names")

    required = {"Cancelled", "Diverted"}
    missing = required - set(records.columns)

    if missing:
        raise ValueError(f"Missing required flag columns: {', '.join(sorted(missing))}")

    if any(column in records.columns for column in OUTPUT_COLUMNS):
        raise ValueError("Input already contains an assessment output column")

    result = records.copy()
    cancelled = cast(pd.Series, result["Cancelled"])
    diverted = cast(pd.Series, result["Diverted"])
    result["operation_flag_group"] = classify_status_flags(cancelled, diverted)
    result["cancelled_flag_issue"] = _flag_issues(cancelled)
    result["diverted_flag_issue"] = _flag_issues(diverted)

    return result
