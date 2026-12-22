from types import MappingProxyType

import pyarrow as pa

FACTS_SCHEMA = pa.schema(
    [
        pa.field("source_row", pa.int64(), nullable=False),
        pa.field("source_sha256", pa.string(), nullable=False),
        pa.field("is_exact_duplicate", pa.bool_(), nullable=False),
        pa.field("candidate_flight_key", pa.string(), nullable=False),
        pa.field("is_candidate_key_repeated", pa.bool_(), nullable=False),
        pa.field("FlightDate", pa.date32(), nullable=False),
        pa.field("OriginAirportID", pa.int64(), nullable=False),
        pa.field("DestAirportID", pa.int64(), nullable=False),
        pa.field("Reporting_Airline", pa.string(), nullable=False),
        pa.field("Flight_Number_Reporting_Airline", pa.string(), nullable=False),
        pa.field("Tail_Number", pa.string()),
        pa.field("Origin", pa.string(), nullable=False),
        pa.field("Dest", pa.string(), nullable=False),
        pa.field("CancellationCode", pa.string()),
        pa.field("CRSDepTime_minutes", pa.int16(), nullable=False),
        pa.field("DepTime_minutes", pa.int16()),
        pa.field("CRSArrTime_minutes", pa.int16(), nullable=False),
        pa.field("ArrTime_minutes", pa.int16()),
        pa.field("DepDelay", pa.float64()),
        pa.field("ArrDelay", pa.float64()),
        pa.field("LateAircraftDelay", pa.float64()),
        pa.field("Cancelled", pa.int8(), nullable=False),
        pa.field("Diverted", pa.int8(), nullable=False),
        pa.field("DivReachedDest", pa.int8()),
    ]
)

LINEAGE_SCHEMA = pa.schema(
    [
        *FACTS_SCHEMA,
        pa.field("retained", pa.bool_(), nullable=False),
        pa.field("retained_source_sha256", pa.string(), nullable=False),
        pa.field("retained_source_row", pa.int64(), nullable=False),
    ]
)

QUARANTINE_SCHEMA = pa.schema(
    [
        pa.field("source_row", pa.int64(), nullable=False),
        pa.field("source_sha256", pa.string(), nullable=False),
        pa.field("is_exact_duplicate", pa.bool_(), nullable=False),
        pa.field("candidate_flight_key", pa.string()),
        pa.field("is_candidate_key_repeated", pa.bool_()),
        pa.field("raw_values_json", pa.string(), nullable=False),
        pa.field("reasons", pa.list_(pa.string()), nullable=False),
    ]
)

ARTIFACTS = MappingProxyType(
    {
        "facts.parquet": FACTS_SCHEMA,
        "lineage.parquet": LINEAGE_SCHEMA,
        "quarantine.parquet": QUARANTINE_SCHEMA,
    }
)
