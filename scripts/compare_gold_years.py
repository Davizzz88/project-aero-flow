"""Verify two completed annual runs without rerunning ingestion or modifying either batch."""

import argparse
import json
from pathlib import Path
from typing import Any

from aeroflow.contract_versions import CURRENT_GOLD_VERSION
from aeroflow.gold.prepare import verify_gold
from aeroflow.gold.session import GoldSession
from aeroflow.infrastructure.catalog import DIGEST
from scripts.benchmark_year import save

GROUPINGS = ((), ("month",), ("airline",), ("origin_id", "destination_id"))


def read(root: Path, name: str) -> dict[str, Any]:
    result: dict[str, Any] = json.loads(
        (root / f"{name}.json").read_text(encoding="utf-8")
    )
    return result


def verify_execution(
    run: dict[str, Any], batch_id: str, reused: bool, *, grouped: bool = False
) -> None:
    execution = run["execution"]
    stages = execution["stages"]
    expected = (
        ["bronze"] * 12 + ["silver"] * 12 if grouped else ["bronze", "silver"] * 12
    )
    if (
        execution["batch_id"] != batch_id
        or execution["status"] != "succeeded"
        or [s["stage"] for s in stages] != expected + ["gold"]
        or any(s["status"] != "succeeded" or s["reused"] != reused for s in stages)
        or execution["summary"]["reused_stages"] != (25 if reused else 0)
    ):
        raise ValueError("Expected a fresh annual build followed by complete reuse")


def compare(
    reference: Path, candidate: Path, *, grouped_candidate: bool = False
) -> dict[str, Any]:
    if reference.samefile(candidate):
        raise ValueError("Use two independent annual roots")
    environments = [read(root, "environment") for root in (reference, candidate)]
    for env in environments:
        env.pop("started_at")
    if environments[0] != environments[1]:
        raise ValueError("Annual run settings or environments differ")
    original = read(reference, "fresh")
    experiment = read(candidate, "fresh")
    batch_id = original["execution"]["batch_id"]
    if not DIGEST.fullmatch(batch_id):
        raise ValueError("Invalid reference batch ID")
    strategy = read(candidate, "strategy")
    if strategy["batch_id"] != batch_id:
        raise ValueError("Strategy and reference batch IDs differ")
    results = {}
    manifests = []
    audits = []
    batches = []
    for label, root, fresh in (
        ("reference", reference, original),
        ("candidate", candidate, experiment),
    ):
        replay = read(root, "replay")
        grouped = grouped_candidate and label == "candidate"
        verify_execution(fresh, batch_id, False, grouped=grouped)
        verify_execution(replay, batch_id, True, grouped=grouped)
        batch = root / "gold" / f"{batch_id}-v{CURRENT_GOLD_VERSION}"
        batches.append(batch)
        manifest = verify_gold(batch, batch_id)
        manifests.append(manifest)
        audit = read(root, "audit")
        if audit["batch_id"] != batch_id:
            raise ValueError("Audit points to another batch")
        audit.pop("wall_seconds")
        audits.append(audit)
        stages = fresh["execution"]["stages"]
        results[label] = {
            "fresh_seconds": fresh["wall_seconds"],
            "stage_seconds": {
                layer: sum(s["duration_seconds"] for s in stages if s["stage"] == layer)
                for layer in ("bronze", "silver", "gold")
            },
            "replay_seconds": replay["wall_seconds"],
            "peak_rss_bytes": fresh["peak_rss_bytes"],
            "gold_peak_temp_db_bytes": fresh.get("gold_peak_temp_db_bytes"),
            "read_bytes": fresh["read_bytes"],
            "write_bytes": fresh["write_bytes"],
        }
    if manifests[0] != manifests[1] or manifests[1]["counts"] != strategy["counts"]:
        raise ValueError("Gold identity, source counts or artifact checksums differ")
    if audits[0] != audits[1]:
        raise ValueError("Annual audit or quality results differ")
    groups = {}
    with GoldSession(batches[0]) as left, GoldSession(batches[1]) as right:
        for dims in GROUPINGS:
            name = ",".join(dims) or "overall"
            rows = left.summarize(dims)
            if rows != right.summarize(dims):
                raise ValueError(f"Gold summaries differ: {name}")
            groups[name] = len(rows)
    return {
        "batch_id": batch_id,
        "year": environments[0]["year"],
        "counts": strategy["counts"],
        "artifacts_sha256": manifests[0]["artifacts_sha256"],
        "matching_groups": groups,
        "strategy": strategy,
        **results,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reference", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    report = compare(args.reference, args.candidate)
    save(args.output, report)
    print(report["matching_groups"])
