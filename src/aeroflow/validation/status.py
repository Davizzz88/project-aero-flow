from decimal import Decimal, InvalidOperation

import pandas as pd

GROUPS = (
    "not_cancelled_not_diverted",
    "cancelled",
    "diverted",
    "both_flagged",
    "other_or_missing",
)


def parse_operation_flag(value: object) -> tuple[int | None, str]:
    """Parse a scalar flag exactly; do not round non-binary values to 0 or 1."""
    if value is None or value is pd.NA:
        return None, "missing"
    text = str(value).strip()

    if not text:
        return None, "missing"

    try:
        number = Decimal(text)
    except InvalidOperation:
        return None, "unrecognized"

    if not number.is_finite() or number not in (Decimal(0), Decimal(1)):
        return None, "unrecognized"

    return int(number), "none"


def classify_status_flags(cancelled: pd.Series, diverted: pd.Series) -> pd.Series:
    """Classify flag combinations without deciding record validity.

    Unrecognized and missing values remain distinguishable from 0/1 groups;
    both flags set is retained for further investigation, not discarded.
    """
    if not cancelled.index.equals(diverted.index):
        raise ValueError("Flag series must have matching indexes")
    combinations: dict[tuple[int | None, int | None], str] = {
        (0, 0): "not_cancelled_not_diverted",
        (1, 0): "cancelled",
        (0, 1): "diverted",
        (1, 1): "both_flagged",
    }
    labels = []

    for cancellation_flag, diversion_flag in zip(
        cancelled.astype("string"), diverted.astype("string"), strict=True
    ):
        pair = (
            parse_operation_flag(cancellation_flag)[0],
            parse_operation_flag(diversion_flag)[0],
        )
        labels.append(combinations.get(pair, "other_or_missing"))

    return pd.Series(labels, index=cancelled.index, dtype="string")
