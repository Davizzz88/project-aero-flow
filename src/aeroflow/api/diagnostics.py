"""Dashboard contracts. Expose operational metadata without local paths or log text."""

from typing import Annotated, Literal

from fastapi import APIRouter, HTTPException, Path, Query
from pydantic import BaseModel, Field

from aeroflow.api.observability import HttpMetrics
from aeroflow.infrastructure.catalog import Catalog
from aeroflow.infrastructure.diagnostics import Summary
from aeroflow.infrastructure.operations import Kind

type Status = Literal["running", "succeeded", "failed", "interrupted"]
type Layer = Literal["bronze", "silver", "gold"]


class Execution(BaseModel):
    execution_id: str
    kind: Kind
    status: Status
    total_sources: int
    started_at: str
    finished_at: str | None
    duration_seconds: float | None
    job_id: str | None
    batch_id: str | None
    error_type: str | None
    summary: Summary | None


class StageCounts(BaseModel):
    stage: Layer
    status: Status
    reused: bool | None
    input_bytes: int | None
    input_rows: int | None
    quarantine_rows: int | None
    retained_rows: int | None
    excluded_exact_duplicates: int | None


class Attempt(StageCounts):
    execution_id: str
    position: int
    run_id: str | None
    file_id: str | None
    batch_id: str | None
    duration_seconds: float | None
    error_type: str | None


class ExecutionDetail(Execution):
    stages: list[Attempt]


class StageMetrics(StageCounts):
    attempts: int
    avg_duration_seconds: float | None
    accepted_rows: int | None
    rows_per_second: float | None
    quarantine_rate: float | None


class ExecutionMetrics(BaseModel):
    kind: Kind
    status: Status
    executions: int
    avg_duration_seconds: float | None


class QueueMetrics(BaseModel):
    status: Literal["pending", "running", "completed", "failed", "interrupted"]
    jobs: int
    avg_wait_seconds: float | None
    avg_duration_seconds: float | None


class CatalogMetrics(BaseModel):
    executions: list[ExecutionMetrics]
    stages: list[StageMetrics]
    queue: list[QueueMetrics]


class EndpointMetrics(BaseModel):
    method: str
    route: str | None
    requests: int
    client_errors: int = Field(alias="4xx")
    server_errors: int = Field(alias="5xx")
    avg_seconds: float
    p95_seconds: float


class Metrics(BaseModel):
    catalog: CatalogMetrics | None
    http: list[EndpointMetrics]


def diagnostics_router(
    catalog: Catalog | None, http: HttpMetrics, *, prefix: str
) -> APIRouter:
    router = APIRouter(prefix=prefix, tags=["Observability"])

    @router.get("/metrics")
    def metrics() -> Metrics:
        """Return local catalog totals and HTTP metrics for this app instance."""
        return Metrics.model_validate(
            {
                "catalog": catalog.operations.metrics() if catalog else None,
                "http": http.snapshot(),
            }
        )

    if catalog is None:
        return router
    store = catalog.operations

    @router.get("/executions")
    def history(
        limit: Annotated[int, Query(ge=1, le=1000)] = 50,
        offset: Annotated[int, Query(ge=0, le=2**63 - 1)] = 0,
    ) -> list[Execution]:
        """List executions newest first. Running executions have no final summary."""
        return [
            Execution.model_validate(row)
            for row in store.history(limit=limit, offset=offset)
        ]

    @router.get("/executions/{execution_id}")
    def detail(
        execution_id: Annotated[str, Path(pattern=r"^[0-9a-f]{32}$")],
    ) -> ExecutionDetail:
        """Inspect one execution with its ordered stage attempts."""
        row = store.detail(execution_id)
        if row is None:
            raise HTTPException(404, "Unknown execution ID")
        return ExecutionDetail.model_validate(row)

    return router
