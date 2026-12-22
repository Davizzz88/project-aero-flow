import re
from datetime import date
from typing import Annotated, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StringConstraints,
    field_validator,
    model_validator,
)

from aeroflow.gold.results import AirportRole, QualityReport

BatchId = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
AirportId = Annotated[int, Field(gt=0, le=2**63 - 1)]
Airline = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class ErrorDetail(BaseModel):
    detail: str


class BatchQuery(BaseModel):
    model_config = ConfigDict(extra="forbid")

    batch_id: BatchId | None = None


class SummaryQuery(BatchQuery):
    start_date: date | None = None
    end_date: date | None = None
    airline: Airline | None = None
    origin_id: AirportId | None = None
    destination_id: AirportId | None = None
    limit: int = Field(50, ge=1, le=100)
    offset: int = Field(0, ge=0)

    @field_validator("start_date", "end_date", mode="before")
    @classmethod
    def require_calendar_date(cls, value: object) -> object:
        # Pydantic also accepts Unix timestamps for dates by default.
        if isinstance(value, str) and not re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value
        ):
            raise ValueError("Use YYYY-MM-DD")

        return value

    @model_validator(mode="after")
    def check_dates(self) -> Self:
        if self.start_date and self.end_date and self.start_date > self.end_date:
            raise ValueError("start_date must be on or before end_date")

        return self


class AirportQuery(SummaryQuery):
    airport_role: AirportRole


class DelayQuery(SummaryQuery):
    group_by: Literal[
        "overall", "date", "month", "year", "weekday", "departure_hour"
    ] = "overall"


class RankingQuery(SummaryQuery):
    group_by: Literal["airport", "airline", "route"]
    airport_role: AirportRole | None = None
    metric: Literal["cancellation", "diversion", "departure_delay", "arrival_delay"]
    minimum_denominator: int = Field(0, ge=0)

    @model_validator(mode="after")
    def check_role(self) -> Self:
        if (self.group_by == "airport") != (self.airport_role is not None):
            raise ValueError("Provide airport_role exactly when grouping by airport")

        return self


class BatchInfo(BaseModel):
    batch_id: BatchId
    gold_version: str
    silver_version: str
    source_count: int
    counts: dict[str, int]
    file_ids: list[str]


class BatchSource(BaseModel):
    file_id: str
    filename: str | None
    selected_copies: int
    counts: dict[str, int]


class Page[T](BaseModel):
    batch_id: BatchId
    total: int
    limit: int
    offset: int
    items: list[T]


class BatchQuality(QualityReport):
    batch_id: BatchId
