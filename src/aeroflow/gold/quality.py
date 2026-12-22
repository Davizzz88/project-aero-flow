import json
from collections import Counter
from pathlib import Path
from typing import Any, cast

import duckdb
import pyarrow.parquet as pq

from aeroflow.contract_versions import GoldContract, gold_contract
from aeroflow.gold.lineage import connect_lineage
from aeroflow.gold.prepare import COUNT_FIELDS, verify_gold
from aeroflow.gold.results import QualityCounts, QualityReport, QuarantineAttribution

ATTRIBUTION_FIELDS = tuple(QuarantineAttribution.__annotations__)


def _attribution(raw: dict[str, Any], field: str, contract: GoldContract) -> str | None:
    names = {
        "flight_date": "FlightDate",
        "airline": "Reporting_Airline",
        "origin_id": "OriginAirportID",
        "destination_id": "DestAirportID",
    }
    value = raw.get(names[field])

    if not isinstance(value, str):
        return None

    value = value.strip()

    if field == "airline":
        return value.upper() if value else None

    if field == "flight_date":
        parsed_date = contract.parse_flight_date(value)
        return parsed_date.isoformat() if parsed_date is not None else None

    airport_id = contract.parse_airport_id(value)
    return str(airport_id) if airport_id is not None else None


def _empty_attribution() -> dict[str, dict[str, Any]]:
    return {
        field: {"provisional": Counter(), "unattributable": 0}
        for field in ATTRIBUTION_FIELDS
    }


def quality_report(batch: Path) -> QualityReport:
    """Report independently reconciled source counts and quarantine reasons."""
    manifest = verify_gold(batch)
    with connect_lineage(batch) as connection:
        return _quality_report_verified(batch, manifest, connection)


def _quality_report_verified(
    batch: Path, manifest: dict[str, Any], connection: duckdb.DuckDBPyConnection
) -> QualityReport:
    contract = gold_contract(manifest["gold_version"])
    sources: dict[str, dict[str, Any]] = {
        digest: {
            "input": 0,
            "silver": 0,
            "quarantine": 0,
            "retained": 0,
            "excluded_exact_duplicates": 0,
            "candidate_repeated_in_source": 0,
            "candidate_repeated_in_selection": 0,
            "quarantine_reasons": Counter(),
            "quarantine_exact_duplicates_in_source": 0,
            "quarantine_candidate_repeated_in_source": 0,
            "quarantine_attribution": _empty_attribution(),
            "selected_copies": manifest["identity"]
            .get("selected_source_copies", {})
            .get(digest, 1),
        }
        for digest in manifest["source_counts"]
    }

    rows = connection.execute(
        """
        SELECT source_sha256, count(*),
               count(*) FILTER (WHERE retained),
               count(*) FILTER (WHERE NOT retained),
               count(*) FILTER (WHERE retained AND is_candidate_key_repeated),
               count(*) FILTER (WHERE retained AND candidate_position > 1)
        FROM numbered_lineage GROUP BY source_sha256
        """
    ).fetchall()

    for digest, silver, retained, excluded, in_source, in_selection in rows:
        if digest not in sources:
            raise ValueError("Unknown source in Gold lineage")

        sources[digest].update(
            {
                "silver": silver,
                "retained": retained,
                "excluded_exact_duplicates": excluded,
                "candidate_repeated_in_source": in_source,
                "candidate_repeated_in_selection": in_selection,
            }
        )

    for chunk in pq.ParquetFile(batch / "quarantine.parquet").iter_batches(
        batch_size=10_000
    ):
        for record in chunk.to_pylist():
            digest = record["source_sha256"]

            if digest not in sources:
                raise ValueError("Unknown source in Gold quarantine")

            sources[digest]["quarantine"] += 1
            sources[digest]["quarantine_exact_duplicates_in_source"] += int(
                record["is_exact_duplicate"]
            )
            sources[digest]["quarantine_candidate_repeated_in_source"] += int(
                record["is_candidate_key_repeated"] is True
            )
            sources[digest]["quarantine_reasons"].update(set(record["reasons"]))
            raw = json.loads(record["raw_values_json"])
            malformed = "row:column_count_mismatch" in record["reasons"]

            for field in ATTRIBUTION_FIELDS:
                value = (
                    None
                    if malformed or not isinstance(raw, dict)
                    else _attribution(raw, field, contract)
                )
                attribution = sources[digest]["quarantine_attribution"][field]

                if value is None:
                    attribution["unattributable"] += 1
                else:
                    attribution["provisional"][value] += 1

    count_names = (
        *COUNT_FIELDS,
        "candidate_repeated_in_source",
        "candidate_repeated_in_selection",
        "quarantine_exact_duplicates_in_source",
        "quarantine_candidate_repeated_in_source",
        "selected_copies",
    )
    total: dict[str, Any] = dict.fromkeys(count_names, 0)
    reasons: Counter[str] = Counter()
    combined_attribution = _empty_attribution()

    for digest, entry in sources.items():
        entry["input"] = entry["silver"] + entry["quarantine"]
        expected = manifest["source_counts"][digest]

        if any(entry[k] != expected[k] for k in COUNT_FIELDS):
            raise ValueError("Gold source counts do not reconcile")

        for name in count_names:
            total[name] += entry[name]
        reasons.update(entry["quarantine_reasons"])
        entry["quarantine_reasons"] = dict(entry["quarantine_reasons"])

        for field in ATTRIBUTION_FIELDS:
            part = entry["quarantine_attribution"][field]

            if (
                sum(part["provisional"].values()) + part["unattributable"]
                != entry["quarantine"]
            ):
                raise ValueError("Quarantine attribution does not reconcile")

            combined_attribution[field]["unattributable"] += part["unattributable"]
            combined_attribution[field]["provisional"].update(part["provisional"])
            part["provisional"] = dict(part["provisional"])

    total["quarantine_reasons"] = dict(reasons)

    for part in combined_attribution.values():
        part["provisional"] = dict(part["provisional"])

    total["quarantine_attribution"] = combined_attribution

    # Counters are plain dictionaries at this boundary.
    for counts in [*sources.values(), total]:
        if counts.keys() != QualityCounts.__required_keys__:
            raise ValueError("Unexpected Gold quality fields")

    return {
        "sources": cast(dict[str, QualityCounts], sources),
        "total": cast(QualityCounts, total),
    }
