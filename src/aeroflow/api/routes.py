import os
import re
import sqlite3
from collections.abc import AsyncIterator, Iterable, Iterator
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import Annotated, Literal

import duckdb
import pyarrow as pa
from fastapi import APIRouter, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse

from aeroflow.api.diagnostics import diagnostics_router
from aeroflow.api.models import (
    AirportQuery,
    BatchId,
    BatchInfo,
    BatchQuality,
    BatchQuery,
    BatchSource,
    DelayQuery,
    ErrorDetail,
    Page,
    RankingQuery,
    SummaryQuery,
)
from aeroflow.api.observability import HttpMetrics, RequestLog
from aeroflow.api.processing import WriteLimits, processing_router
from aeroflow.contract_versions import CURRENT_GOLD_VERSION
from aeroflow.gold.prepare import verify_gold
from aeroflow.gold.query import rank_metrics
from aeroflow.gold.results import AirportRole, RankedRow, SummaryRow
from aeroflow.gold.session import GoldSession
from aeroflow.infrastructure.catalog import Catalog
from aeroflow.infrastructure.observability import event
from aeroflow.jobs import worker

GROUPS = {
    "airport": ("airport_id",),
    "airline": ("airline",),
    "route": ("origin_id", "destination_id"),
}


@contextmanager
def _gold_errors() -> Iterator[None]:
    try:
        yield
    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        AttributeError,
        duckdb.Error,
        pa.ArrowException,
    ) as exc:
        raise HTTPException(
            503, "Gold batch is unavailable or failed verification"
        ) from exc


def _page[T](batch_id: str, query: SummaryQuery, rows: list[T]) -> Page[T]:
    return Page(
        batch_id=batch_id,
        total=len(rows),
        limit=query.limit,
        offset=query.offset,
        items=rows[query.offset : query.offset + query.limit],
    )


def create_app(
    batches: Iterable[Path] | None = None,
    *,
    data_root: Path | None = None,
    max_upload_bytes: int | None = None,
) -> FastAPI:
    """Choose a writable data root or the legacy read-only selection explicitly."""
    if batches is None and data_root is None:
        configured = os.getenv("AEROFLOW_BATCH")
        root = os.getenv("AEROFLOW_DATA_ROOT")
        data_root = Path(root) if root else None
        batches = [Path(configured)] if configured else None

    if data_root is not None and batches is not None:
        raise ValueError("Choose either AEROFLOW_DATA_ROOT or read-only AEROFLOW_BATCH")

    fixed: dict[str, Path] = {}

    for path in batches or ():
        match = re.fullmatch(rf"([0-9a-f]{{64}})-v{CURRENT_GOLD_VERSION}", path.name)

        if not match or match[1] in fixed:
            raise ValueError(
                "Expected distinct Gold batch directories for the current version"
            )

        fixed[match[1]] = path.absolute()

    store = Catalog(data_root) if data_root is not None else None

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if store is None:
            yield
        else:
            with worker(store):
                yield

    app = FastAPI(title="AeroFlow Intelligence", version="1.2.0", lifespan=lifespan)
    prefix = "/api/v1"

    if store is not None:
        if max_upload_bytes is None:
            max_upload_bytes = int(os.getenv("AEROFLOW_MAX_UPLOAD_BYTES", "536870912"))

        if max_upload_bytes < 1:
            raise ValueError("Upload limit must be positive")

        app.add_middleware(WriteLimits, max_upload_bytes=max_upload_bytes)
        app.include_router(processing_router(store, max_upload_bytes, prefix=prefix))

    app.state.http_metrics = HttpMetrics()
    app.include_router(diagnostics_router(store, app.state.http_metrics, prefix=prefix))
    app.add_middleware(
        RequestLog, metrics=app.state.http_metrics, root=store.root if store else None
    )

    @app.exception_handler(sqlite3.Error)
    async def unavailable(request: Request, exc: sqlite3.Error) -> JSONResponse:
        return JSONResponse({"detail": "Catalog unavailable"}, status_code=503)

    queries = APIRouter(
        prefix=prefix,
        responses={
            404: {"model": ErrorDetail, "description": "Unknown batch ID"},
            409: {"model": ErrorDetail, "description": "Batch selection required"},
            503: {"model": ErrorDetail, "description": "Gold unavailable"},
        },
    )

    def available() -> dict[str, Path]:
        return store.batches() if store is not None else fixed

    def select(batch_id: str | None) -> tuple[str, Path]:
        catalog = available()

        if batch_id is None:
            if not catalog:
                raise HTTPException(503, "No Gold batches configured")

            if len(catalog) != 1:
                raise HTTPException(409, "Specify batch_id to select a Gold batch")

            batch_id = next(iter(catalog))

        if batch_id not in catalog:
            raise HTTPException(404, "Unknown Gold batch")

        event("batch.selected", batch_id=batch_id)
        return batch_id, catalog[batch_id]

    def summary(
        query: SummaryQuery,
        dimensions: tuple[str, ...],
        role: AirportRole | None = None,
    ) -> tuple[str, list[SummaryRow]]:
        batch_id, path = select(query.batch_id)
        filters = query.model_dump(
            include={"airline", "origin_id", "destination_id"}, exclude_none=True
        )

        with _gold_errors(), GoldSession(path, expected_batch_id=batch_id) as session:
            rows = session.summarize(
                dimensions,
                airport_role=role,
                start_date=query.start_date,
                end_date=query.end_date,
                filters=filters,
            )

        return batch_id, rows

    @app.get(prefix + "/health")
    def health() -> dict[str, Literal["ok"]]:
        """Check process liveness without reading Gold."""
        return {"status": "ok"}

    def describe(batch_id: str, path: Path) -> BatchInfo:
        with _gold_errors():
            manifest = verify_gold(path, batch_id)

            return BatchInfo(
                batch_id=batch_id,
                gold_version=manifest["gold_version"],
                silver_version=manifest["identity"]["silver_version"],
                source_count=len(manifest["source_counts"]),
                counts=manifest["counts"],
                file_ids=list(manifest["source_counts"]),
            )

    @app.get(prefix + "/batches", responses={503: {"model": ErrorDetail}})
    def list_batches() -> list[BatchInfo]:
        """Verify the configured batches and list their source and row counts."""
        return [describe(key, path) for key, path in available().items()]

    if store is not None:

        @queries.get("/batches/{batch_id}")
        def batch_details(batch_id: BatchId) -> BatchInfo:
            return describe(*select(batch_id))

        @queries.get("/batches/{batch_id}/files")
        def batch_sources(batch_id: BatchId) -> list[BatchSource]:
            _, path = select(batch_id)
            filenames = {file.file_id: file.filename for file in store.files()}

            with _gold_errors():
                manifest = verify_gold(path, batch_id)
                copies = manifest["identity"].get("selected_source_copies", {})

                return [
                    BatchSource(
                        file_id=key,
                        filename=filenames.get(key),
                        selected_copies=copies.get(key, 1),
                        counts=counts,
                    )
                    for key, counts in manifest["source_counts"].items()
                ]

    @queries.get("/quality")
    def quality(query: Annotated[BatchQuery, Query()]) -> BatchQuality:
        """Return quality totals and attribution for the complete batch."""
        batch_id, path = select(query.batch_id)

        with _gold_errors(), GoldSession(path, expected_batch_id=batch_id) as session:
            return {"batch_id": batch_id, **session.quality_report()}

    @queries.get("/airports")
    def airports(query: Annotated[AirportQuery, Query()]) -> Page[SummaryRow]:
        """Group by origin or scheduled destination airport."""
        batch_id, rows = summary(query, GROUPS["airport"], query.airport_role)
        return _page(batch_id, query, rows)

    @queries.get("/airlines")
    def airlines(query: Annotated[SummaryQuery, Query()]) -> Page[SummaryRow]:
        """Group by reporting airline."""
        batch_id, rows = summary(query, GROUPS["airline"])
        return _page(batch_id, query, rows)

    @queries.get("/routes")
    def routes(query: Annotated[SummaryQuery, Query()]) -> Page[SummaryRow]:
        """Group by directed origin and scheduled destination pair."""
        batch_id, rows = summary(query, GROUPS["route"])
        return _page(batch_id, query, rows)

    @queries.get("/delays")
    def delays(query: Annotated[DelayQuery, Query()]) -> Page[SummaryRow]:
        """Summarize delay rates and quantiles overall or by time period."""
        dimensions = () if query.group_by == "overall" else (query.group_by,)
        batch_id, rows = summary(query, dimensions)
        return _page(batch_id, query, rows)

    @queries.get("/rankings")
    def rankings(query: Annotated[RankingQuery, Query()]) -> Page[RankedRow]:
        """Rank groups by descending rate before pagination, preserving ties."""
        batch_id, rows = summary(query, GROUPS[query.group_by], query.airport_role)
        ranked = rank_metrics(
            rows, query.metric, minimum_denominator=query.minimum_denominator
        )

        return _page(batch_id, query, ranked)

    app.include_router(queries)

    return app
