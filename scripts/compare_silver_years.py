"""Check Silver manifests, journal and catalog before the full Gold comparison."""

import argparse
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any

from aeroflow.contract_versions import CURRENT_GOLD_VERSION, CURRENT_SILVER_VERSION
from aeroflow.infrastructure.catalog import DIGEST
from aeroflow.ingestion.bronze import verify_bronze
from aeroflow.validation.silver import verify_silver
from scripts.benchmark_year import save
from scripts.compare_gold_years import compare, read, verify_execution


def readonly(path: Path) -> sqlite3.Connection:
    return sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)


def verify_layers(root: Path, *, grouped: bool = False) -> list[dict[str, Any]]:
    fresh, replay = read(root, "fresh"), read(root, "replay")
    batch_id = fresh["execution"]["batch_id"]
    if not DIGEST.fullmatch(batch_id):
        raise ValueError("Invalid Gold batch ID")
    batch = root / "gold" / f"{batch_id}-v{CURRENT_GOLD_VERSION}"
    sources = read(batch, "manifest")["identity"]["sources"]
    expected = {s["sha256"]: s["artifacts"] for s in sources}
    if len(expected) != 12 or len(sources) != 12:
        raise ValueError("Expected twelve distinct monthly sources")

    manifests = []
    with (
        closing(readonly(root / "catalog.sqlite3")) as catalog,
        closing(readonly(root / "silver" / "ingestion_runs.sqlite3")) as journal,
    ):
        catalog.row_factory = sqlite3.Row
        if (
            {row[0] for row in catalog.execute("SELECT file_id FROM files")}
            != set(expected)
            or [
                tuple(row)
                for row in catalog.execute("SELECT batch_id, gold_version FROM batches")
            ]
            != [(batch_id, CURRENT_GOLD_VERSION)]
            or catalog.execute("PRAGMA foreign_key_check").fetchone()
            or catalog.execute("PRAGMA quick_check").fetchone()[0] != "ok"
        ):
            raise ValueError("Catalog and annual batch differ")
        for run in (fresh, replay):
            verify_execution(run, batch_id, run is replay, grouped=grouped)
            execution = run["execution"]
            saved = catalog.execute(
                "SELECT status, batch_id, total_sources FROM executions WHERE execution_id=?",
                (execution["execution_id"],),
            ).fetchone()
            if not saved or tuple(saved) != ("succeeded", batch_id, 12):
                raise ValueError("Annual execution missing from catalog")
            stages = [
                dict(row)
                for row in catalog.execute(
                    "SELECT * FROM execution_stages WHERE execution_id=? ORDER BY position",
                    (execution["execution_id"],),
                )
            ]
            if stages != execution["stages"]:
                raise ValueError("Catalog and saved execution differ")
            bronze = [s["file_id"] for s in stages if s["stage"] == "bronze"]
            silver = [s for s in stages if s["stage"] == "silver"]
            if bronze != [s["file_id"] for s in silver]:
                raise ValueError("Bronze and Silver source order differs")
            for pos, stage in enumerate(silver):
                digest = stage["file_id"]
                if digest not in expected or not DIGEST.fullmatch(digest):
                    raise ValueError("Silver source absent from Gold")
                name = f"{digest}-v{CURRENT_SILVER_VERSION}"
                logged = journal.execute(
                    "SELECT status, checksum, object_name FROM runs WHERE run_id=?",
                    (stage["run_id"],),
                ).fetchone()
                if logged != ("succeeded", digest, name):
                    raise ValueError("Silver journal and catalog differ")
                if run is fresh:
                    verify_bronze(root / "bronze" / f"{digest}.raw")
                    manifest = verify_silver(root / "silver" / name, digest)
                    manifest.pop("created_at_utc")
                    if manifest["artifacts_sha256"] != expected[digest]:
                        raise ValueError("Silver artifacts differ from Gold identity")
                    manifests.append(manifest)
                counts = manifests[pos]["counts"]
                if (
                    manifests[pos]["source_sha256"] != digest
                    or stage["input_rows"] != counts["input"]
                    or stage["quarantine_rows"] != counts["quarantine"]
                ):
                    raise ValueError("Silver stages and manifest differ")
    if {m["source_sha256"] for m in manifests} != set(expected):
        raise ValueError("Missing monthly Silver build")
    return manifests


def compare_years(reference: Path, candidate: Path) -> dict[str, Any]:
    experiment = read(candidate, "silver-experiment")
    grouped = "workers" in experiment
    actual = verify_layers(candidate, grouped=grouped)
    if verify_layers(reference) != actual:
        raise ValueError("Silver manifests differ")
    builds = experiment["builds"]
    if (
        experiment["alternatives"] != [5, 6, 7]
        or experiment["variant"] != "fast"
        or len(builds) != 12
        or any(
            b["source_sha256"] != m["source_sha256"] or b["counts"] != m["counts"]
            for b, m in zip(builds, actual, strict=True)
        )
    ):
        raise ValueError("Integrated writer report differs from Silver")
    report = compare(reference, candidate, grouped_candidate=grouped)
    report["silver"] = {
        "matching_manifests": len(actual),
        "matching_parquets": sum(len(m["artifacts_sha256"]) for m in actual),
        "limits": experiment["limits"],
        "spills": sum(b["spill_reason"] != "none" for b in builds),
    }
    for name, root in (("reference", reference), ("candidate", candidate)):
        fresh = read(root, "fresh")
        report[name]["cpu_seconds"] = fresh["cpu_seconds"]
        report[name]["silver_peak_temp_db_bytes"] = fresh.get(
            "silver_peak_temp_db_bytes"
        )
        report[name]["monthly_silver_seconds"] = [
            s["duration_seconds"]
            for s in fresh["execution"]["stages"]
            if s["stage"] == "silver"
        ]
    if grouped:
        workers = experiment["workers"]
        if len({b["pid"] for b in builds}) != workers or any(
            b["worker_reused"] for b in builds
        ):
            raise ValueError("Expected all workers and fresh monthly builds")
        memory = read(candidate, "memory-fresh")
        report["parallel"] = {
            "workers": workers,
            "fresh": memory,
            "replay": read(candidate, "memory-replay"),
            "worker_seconds": [b["wall_seconds"] for b in builds],
            "worker_cpu_seconds": sum(b["cpu_seconds"] for b in builds),
            "peak_sampled_bytes": max(v["peak_bytes"] for v in memory.values()),
        }
        # Process counters gathered by benchmark_year only cover the coordinator.
        details = report["candidate"]
        for key in ("cpu_seconds", "read_bytes", "write_bytes", "peak_rss_bytes"):
            details["coordinator_" + key] = details.pop(key)
        details["coordinator_silver_seconds"] = details.pop("monthly_silver_seconds")
        stages = details["stage_seconds"]
        stages["coordinator_silver"] = stages.pop("silver")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", required=True, type=Path)
    parser.add_argument("--candidate", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    result = compare_years(args.reference, args.candidate)
    save(args.output, result)
    print(result["silver"], result["matching_groups"])
