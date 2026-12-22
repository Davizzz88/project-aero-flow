from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date
from types import MappingProxyType

import pyarrow as pa

from aeroflow.gold import contract_v2_schemas
from aeroflow.validation.silver_v7_field_rules import (
    parse_airport_id,
    parse_flight_date,
)

CURRENT_SILVER_VERSION = "7"
CURRENT_GOLD_VERSION = "2"


@dataclass(frozen=True)
class GoldContract:
    silver_version: str
    facts_schema: pa.Schema
    lineage_schema: pa.Schema
    quarantine_schema: pa.Schema
    artifacts: Mapping[str, pa.Schema]
    parse_airport_id: Callable[[str], int | None]
    parse_flight_date: Callable[[str], date | None]


GOLD_CONTRACTS: Mapping[str, GoldContract] = MappingProxyType(
    {
        "2": GoldContract(
            silver_version="7",
            facts_schema=contract_v2_schemas.FACTS_SCHEMA,
            lineage_schema=contract_v2_schemas.LINEAGE_SCHEMA,
            quarantine_schema=contract_v2_schemas.QUARANTINE_SCHEMA,
            artifacts=contract_v2_schemas.ARTIFACTS,
            parse_airport_id=parse_airport_id,
            parse_flight_date=parse_flight_date,
        ),
    }
)


def gold_contract(version: str) -> GoldContract:
    """Return an implemented Gold contract or reject the selected version."""
    try:
        return GOLD_CONTRACTS[version]
    except KeyError as exc:
        raise ValueError(f"No implementation for Gold contract v{version}") from exc
