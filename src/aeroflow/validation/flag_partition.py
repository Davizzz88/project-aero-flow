from dataclasses import dataclass

import pandas as pd

from aeroflow.validation.flag_checks import assess_operation_flags


@dataclass
class FlagPartitions:
    flags_accepted: pd.DataFrame
    quarantine: pd.DataFrame
    review: pd.DataFrame


def partition_by_flags(records: pd.DataFrame) -> FlagPartitions:
    """Partition all input rows without asserting full flight-record validity.

    Missing or unrecognized flags go to quarantine with per-field reasons.
    When both recognized flags are set, retain the row for further review.
    """
    assessed = assess_operation_flags(records)
    issue = assessed["cancelled_flag_issue"].ne("none") | assessed[
        "diverted_flag_issue"
    ].ne("none")
    review = ~issue & assessed["operation_flag_group"].eq("both_flagged")
    accepted = ~issue & ~review

    return FlagPartitions(
        flags_accepted=assessed.loc[accepted].copy(),
        quarantine=assessed.loc[issue].copy(),
        review=assessed.loc[review].copy(),
    )
