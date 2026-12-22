"""Field rules fixed for Silver v7 and the supported Gold v2 contract."""

import re
from datetime import date

MAX_AIRPORT_ID = str(2**63 - 1)


def parse_flight_date(value: str) -> date | None:
    value = value.strip()

    if not re.fullmatch(r"(?:[0-9]{8}|[0-9]{4}-[0-9]{2}-[0-9]{2})", value):
        return None

    try:
        return date.fromisoformat(value)
    except ValueError:
        return None


def parse_airport_id(value: str) -> int | None:
    value = value.strip()
    digits = value.lstrip("0")

    if (
        not re.fullmatch(r"[0-9]+", value)
        or not digits
        or len(digits) > len(MAX_AIRPORT_ID)
        or (len(digits) == len(MAX_AIRPORT_ID) and digits > MAX_AIRPORT_ID)
    ):
        return None

    return int(digits)
