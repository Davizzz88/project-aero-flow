from datetime import date
from pathlib import Path
from types import TracebackType
from typing import Any, Self

import duckdb

from aeroflow.gold.lineage import connect_lineage
from aeroflow.gold.prepare import verify_gold
from aeroflow.gold.quality import _quality_report_verified
from aeroflow.gold.query import _summarize_verified
from aeroflow.gold.results import AirportRole, QualityReport, SummaryRow


class GoldSession:
    """Verify a batch on opening; do not modify its files until closing.

    This is not a snapshot and does not detect changes during the session.
    Open a new session to verify the batch again. Sessions are not thread-safe.
    """

    def __init__(self, batch: Path, *, expected_batch_id: str | None = None) -> None:
        self._batch = Path(batch).absolute()
        self._manifest = verify_gold(self._batch, expected_batch_id)
        self._connection: duckdb.DuckDBPyConnection | None = connect_lineage(
            self._batch
        )

    def __enter__(self) -> Self:
        self._open_connection()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()

    def _open_connection(self) -> duckdb.DuckDBPyConnection:
        if self._connection is None:
            raise RuntimeError("Gold session is closed")

        return self._connection

    def close(self) -> None:
        if self._connection is not None:
            connection = self._connection
            self._connection = None
            connection.close()

    def summarize(
        self,
        dimensions: tuple[str, ...],
        *,
        airport_role: AirportRole | None = None,
        start_date: date | None = None,
        end_date: date | None = None,
        filters: dict[str, Any] | None = None,
    ) -> list[SummaryRow]:
        return _summarize_verified(
            dimensions,
            self._open_connection(),
            airport_role=airport_role,
            start_date=start_date,
            end_date=end_date,
            filters=filters,
        )

    def quality_report(self) -> QualityReport:
        return _quality_report_verified(
            self._batch, self._manifest, self._open_connection()
        )
