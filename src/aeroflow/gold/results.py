from datetime import date as Date
from typing import Literal, TypedDict

AirportRole = Literal["origin", "destination"]


class Dimensions(TypedDict, total=False):
    date: Date
    weekday: int
    month: Date
    year: int
    airline: str
    origin_id: int
    destination_id: int
    departure_hour: str
    airport_id: int
    airport_role: AirportRole


class SummaryRow(Dimensions):
    origin_codes: list[str] | None
    destination_codes: list[str] | None
    accepted_before_exact_dedup: int
    exact_duplicates_excluded: int
    records: int
    candidate_repeated_in_source: int
    candidate_repeated_in_selection: int
    cancelled: int
    diverted: int
    excluded_cancelled: int
    excluded_diverted: int
    excluded_departure_denominator: int
    excluded_departure_delayed: int
    excluded_arrival_denominator: int
    excluded_arrival_delayed: int
    departure_status_excluded: int
    departure_missing: int
    departure_denominator: int
    departure_delayed: int
    arrival_status_excluded: int
    arrival_missing: int
    arrival_denominator: int
    arrival_delayed: int
    departure_all_quantiles: list[float] | None
    departure_delayed_quantiles: list[float] | None
    arrival_all_quantiles: list[float] | None
    arrival_delayed_quantiles: list[float] | None
    cancellation_rate: float | None
    diversion_rate: float | None
    departure_delay_rate: float | None
    arrival_delay_rate: float | None


class RankedRow(SummaryRow):
    rank: int | None


class Attribution(TypedDict):
    provisional: dict[str, int]
    unattributable: int


class QuarantineAttribution(TypedDict):
    flight_date: Attribution
    airline: Attribution
    origin_id: Attribution
    destination_id: Attribution


class QualityCounts(TypedDict):
    input: int
    silver: int
    quarantine: int
    retained: int
    excluded_exact_duplicates: int
    candidate_repeated_in_source: int
    candidate_repeated_in_selection: int
    quarantine_exact_duplicates_in_source: int
    quarantine_candidate_repeated_in_source: int
    selected_copies: int
    quarantine_reasons: dict[str, int]
    quarantine_attribution: QuarantineAttribution


class QualityReport(TypedDict):
    sources: dict[str, QualityCounts]
    total: QualityCounts
