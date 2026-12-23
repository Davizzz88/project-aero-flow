import argparse
import csv
import json
import os
import sqlite3
import sys
from collections.abc import Sequence
from dataclasses import asdict
from datetime import date
from importlib.metadata import version
from pathlib import Path
from statistics import median
from time import perf_counter

import duckdb

from aeroflow.gold.audit import audit_months
from aeroflow.gold.prepare import Source, prepare_gold
from aeroflow.gold.quality import quality_report
from aeroflow.gold.query import DIMENSIONS, rank_metrics, summarize
from aeroflow.gold.session import GoldSession
from aeroflow.infrastructure.catalog import DIGEST, Catalog
from aeroflow.infrastructure.observability import (
    Field,
    bind,
    listen,
    log_level,
    log_root,
    operation,
)
from aeroflow.ingestion.local import ingest_local
from aeroflow.pipeline import PipelineInput, run_pipeline_many
from aeroflow.validation.silver import build_silver


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="aeroflow",
        description="Process local BTS files and query a selected Gold batch.",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {version('aeroflow-intelligence')}",
    )

    commands = parser.add_subparsers(dest="command", required=True)

    write = argparse.ArgumentParser(add_help=False)
    write.add_argument(
        "--data-root",
        type=Path,
        default=Path("data"),
        help="Parent of bronze, silver and gold (default: data)",
    )

    ingest = commands.add_parser(
        "ingest", parents=[write], help="Publish a local file to Bronze"
    )
    ingest.add_argument("--source", type=Path, required=True)
    ingest.add_argument(
        "--description", help="Source provenance (default: local filename)"
    )

    silver = commands.add_parser(
        "silver", parents=[write], help="Validate a verified Bronze CSV"
    )
    silver.add_argument("--bronze", type=Path, required=True)

    gold = commands.add_parser(
        "gold", parents=[write], help="Combine explicit Bronze/Silver pairs"
    )
    gold.add_argument(
        "--pair",
        nargs=2,
        metavar=("BRONZE", "SILVER"),
        action="append",
        required=True,
        type=Path,
    )

    pipeline = commands.add_parser(
        "pipeline", parents=[write], help="Run all stages for one or more CSVs"
    )
    pipeline.add_argument(
        "--source",
        type=Path,
        action="append",
        required=True,
        help="Repeat for each CSV",
    )
    pipeline.add_argument(
        "--description", action="append", help="Supply once per CSV, in input order"
    )

    commands.add_parser("metrics", parents=[write], help="Show catalog metrics")
    history = commands.add_parser(
        "history", parents=[write], help="List recent executions"
    )
    history.add_argument("--limit", type=int, default=50, help="1 to 1000 executions")
    history.add_argument("--offset", type=int, default=0)
    detail = commands.add_parser(
        "execution", parents=[write], help="Inspect a recorded execution and its stages"
    )
    detail.add_argument("execution_id")

    read = argparse.ArgumentParser(add_help=False)
    batch = os.getenv("AEROFLOW_BATCH")
    read.add_argument(
        "--batch",
        type=Path,
        default=batch,
        required=not batch,
        help="Gold batch directory (or AEROFLOW_BATCH)",
    )

    audit = commands.add_parser(
        "audit",
        parents=[read],
        help="Check quality or audit expected months against BTS",
    )
    audit.add_argument(
        "--month", action="append", metavar="YYYY-MM", help="Expected month, repeatable"
    )
    audit.add_argument("--airport-lookup", type=Path)

    query = argparse.ArgumentParser(add_help=False, parents=[read])
    query.add_argument(
        "--group-by",
        choices=[*DIMENSIONS, "airport_id"],
        action="append",
        default=[],
        help="Repeat for multiple dimensions",
    )
    query.add_argument("--airport-role", choices=["origin", "destination"])
    query.add_argument(
        "--start-date",
        type=date.fromisoformat,
        metavar="YYYY-MM-DD",
        help="First flight date, inclusive",
    )
    query.add_argument(
        "--end-date",
        type=date.fromisoformat,
        metavar="YYYY-MM-DD",
        help="Last flight date, inclusive",
    )
    query.add_argument("--airline")
    query.add_argument("--origin-id", type=int)
    query.add_argument("--destination-id", type=int)

    report = commands.add_parser(
        "report",
        parents=[query],
        help="Summarize observations and optionally rank groups",
    )
    report.add_argument(
        "--rank",
        choices=["cancellation", "diversion", "departure_delay", "arrival_delay"],
    )
    report.add_argument(
        "--minimum-denominator",
        type=int,
        help="Minimum observations for the ranked rate",
    )

    benchmark = commands.add_parser(
        "benchmark",
        parents=[query],
        help="Time session creation and repeated Gold queries",
    )
    benchmark.add_argument(
        "--repeat", type=int, default=3, help="Queries per session (default: 3)"
    )
    return parser


def _execute(args: argparse.Namespace, parser: argparse.ArgumentParser) -> object:
    if args.command in {"metrics", "history", "execution"}:
        if not (args.data_root / "catalog.sqlite3").is_file():
            raise ValueError("No catalog found under the selected data root")
        store = Catalog(args.data_root).operations
        if args.command == "metrics":
            return store.metrics()
        if args.command == "history":
            return store.history(limit=args.limit, offset=args.offset)
        detail = store.detail(args.execution_id)
        if detail is None:
            raise ValueError("Unknown execution ID")
        return detail
    if args.command == "ingest":
        description = (
            args.description
            if args.description is not None
            else f"Local file: {args.source.name}"
        )

        catalog = Catalog(args.data_root)
        with catalog.operations.track("bronze", 1):
            bronze = ingest_local(args.source, args.data_root / "bronze", description)
            catalog.register_file(bronze)
            return {"bronze": bronze}

    if args.command == "silver":
        with Catalog(args.data_root).operations.track("silver", 1):
            return {"silver": build_silver(args.bronze, args.data_root / "silver")}

    if args.command == "gold":
        pairs = [Source(bronze, silver) for bronze, silver in args.pair]

        catalog = Catalog(args.data_root)
        with catalog.operations.track("gold", len(pairs)) as recording:
            gold = prepare_gold(pairs, args.data_root / "gold")
            catalog.register_batch(gold, recording=recording)
            return {"gold": gold}

    if args.command == "pipeline":
        descriptions = args.description or [
            f"Local file: {path.name}" for path in args.source
        ]

        if len(descriptions) != len(args.source):
            parser.error(
                "provide one --description per --source or omit all descriptions"
            )

        inputs = [
            PipelineInput(path, desc)
            for path, desc in zip(args.source, descriptions, strict=True)
        ]

        result = run_pipeline_many(inputs, args.data_root)
        bind(batch_id=result.batch_id)
        return asdict(result)

    batch_id = args.batch.name.partition("-")[0]
    if DIGEST.fullmatch(batch_id):
        bind(batch_id=batch_id)

    if args.command == "audit":
        if bool(args.month) != bool(args.airport_lookup):
            parser.error("--month and --airport-lookup must be used together")

        if not args.month:
            return quality_report(args.batch)

        try:
            months = [date.fromisoformat(f"{month}-01") for month in args.month]
        except ValueError:
            parser.error("--month must be YYYY-MM")

        if len(set(months)) != len(months):
            parser.error("repeated --month")

        return asdict(audit_months(args.batch, months, args.airport_lookup))

    return _query(args, parser)


def _query(args: argparse.Namespace, parser: argparse.ArgumentParser) -> object:

    if "airport_id" in args.group_by and not args.airport_role:
        parser.error("airport_id requires --airport-role")

    if len(set(args.group_by)) != len(args.group_by):
        parser.error("repeated --group-by dimension")

    if args.start_date and args.end_date and args.start_date > args.end_date:
        parser.error("--start-date must not follow --end-date")

    options = {
        "airport_role": args.airport_role,
        "start_date": args.start_date,
        "end_date": args.end_date,
        "filters": {
            k: v
            for k, v in vars(args).items()
            if k in ("airline", "origin_id", "destination_id") and v is not None
        },
    }

    dimensions = tuple(args.group_by)

    if args.command == "report":
        if args.minimum_denominator is not None and (
            not args.rank or args.minimum_denominator < 0
        ):
            parser.error(
                "--minimum-denominator requires --rank and a non-negative integer"
            )

        rows = summarize(args.batch, dimensions, **options)

        if args.rank:
            return rank_metrics(
                rows, args.rank, minimum_denominator=args.minimum_denominator or 0
            )

        return rows

    if args.repeat < 1:
        parser.error("--repeat must be positive")

    start = perf_counter()

    with GoldSession(args.batch) as session:
        open_seconds = perf_counter() - start
        timings = []
        groups = 0

        for _ in range(args.repeat):
            start = perf_counter()
            groups = len(session.summarize(dimensions, **options))
            timings.append(perf_counter() - start)

    return {
        "session_open_seconds": open_seconds,
        "query_seconds": timings,
        "median_seconds": median(timings),
        "groups": groups,
    }


def _encode(value: object) -> str:
    if isinstance(value, date):
        return value.isoformat()

    if isinstance(value, Path):
        return str(value)

    raise TypeError(f"Cannot serialize {type(value).__name__}")


class _Terminal:
    """Render existing events without polling SQLite or writing to stdout."""

    def __init__(self) -> None:
        self.source = 0

    def __call__(self, name: str, fields: dict[str, Field]) -> None:
        layer = fields.get("stage")
        if name == "source.selected":
            self.source += 1
            return
        rows = fields.get("input_rows")
        if name == "execution.summary":
            duration = fields["duration_seconds"]
            lines = [
                f"Completed in {duration:.2f}s | execution {fields['execution_id']}",
                f"Sources {fields['sources']} | reused stages {fields['reused_stages']}",
            ]
            if rows is not None:
                lines.append(
                    f"Input {rows} | accepted {fields['accepted_rows']} | quarantined {fields['quarantine_rows']}"
                )
            if (rate := fields.get("quarantine_rate")) is not None:
                lines.append(f"Quarantine rate {rate:.4%}")
            if fields.get("retained_rows") is not None:
                lines.append(
                    f"Retained {fields['retained_rows']} | exact duplicates excluded {fields['excluded_exact_duplicates']}"
                )
            if isinstance(alerts := fields.get("alerts"), list) and alerts:
                lines.append(f"Alerts | {', '.join(alerts)}")
            text = "\n".join(lines)
        elif layer and name == f"{layer}.started":
            source = (
                f" {self.source}/{fields['sources']}"
                if layer == "silver" and self.source
                else ""
            )
            text = f"{str(layer).title()}{source} started"
        elif name == "stage.progress":
            text = f"{str(layer).title()} | rows {rows} | quarantined {fields['quarantine_rows']}"
        elif layer and name == f"{layer}.completed":
            state = "reused" if fields.get("reused") else "completed"
            text = f"{str(layer).title()} {state} in {fields['duration_seconds']:.2f}s"
        elif name in {"cli.failed", "cli.interrupted", "summary.unavailable"}:
            text = f"{name} | execution {fields['execution_id']}"
        else:
            return
        print(text, file=sys.stderr, flush=True)


def main(argv: Sequence[str] | None = None) -> int:
    parser = _parser()
    args = parser.parse_args(argv)

    try:
        root = (
            args.data_root.absolute()
            if args.command in {"pipeline", "ingest", "silver", "gold"}
            else None
        )
        interactive = (
            root is not None
            and sys.stderr is not None
            and sys.stderr.isatty()
            and log_level() is None
        )
        with (
            log_root(root),
            listen(_Terminal() if interactive else None),
            operation("cli", root=True, command=args.command),
        ):
            result = _execute(args, parser)
            print(json.dumps(result, allow_nan=False, default=_encode))
    except (
        OSError,
        ValueError,
        RuntimeError,
        LookupError,
        csv.Error,
        sqlite3.Error,
        duckdb.Error,
    ) as exc:
        if log_level() is None:
            print(f"aeroflow: {exc}", file=sys.stderr)

        return 1

    return 0
