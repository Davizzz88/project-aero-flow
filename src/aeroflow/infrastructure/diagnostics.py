"""Shared execution summaries and historical comparisons."""

import json
import logging
import sqlite3
from dataclasses import dataclass
from statistics import quantiles
from typing import Literal

from aeroflow.infrastructure.observability import event

type Alert = Literal[
    "failed", "interrupted", "quarantine", "high_quarantine", "slow_processing"
]


@dataclass(frozen=True)
class Summary:
    duration_seconds: float | None
    input_bytes: int | None
    input_rows: int | None
    accepted_rows: int | None
    quarantine_rows: int | None
    quarantine_rate: float | None
    retained_rows: int | None
    excluded_exact_duplicates: int | None
    reused_stages: int
    alerts: list[Alert]


# Gold counts distinct sources once, even when the client selected a file twice.
# A failed multi-source run has no complete batch totals. Progress stays available.
SUMMARY_SQL = """
CASE WHEN e.status <> 'running' THEN (
    SELECT json_object(
        'duration_seconds', e.duration_seconds,
        'input_bytes', (SELECT sum(input_bytes) FROM execution_stages
                        WHERE execution_id=e.execution_id AND stage='bronze' AND status='succeeded'),
        'input_rows', max(input_rows),
        'accepted_rows', max(input_rows - quarantine_rows),
        'quarantine_rows', max(quarantine_rows),
        'quarantine_rate', 1.0 * max(quarantine_rows) / nullif(max(input_rows),0),
        'retained_rows', max(retained_rows),
        'excluded_exact_duplicates', max(excluded_exact_duplicates),
        'reused_stages', (SELECT count(*) FROM execution_stages
                          WHERE execution_id=e.execution_id AND reused=1 AND status='succeeded'),
        'alerts', (SELECT json_group_array(code) FROM execution_alerts
                   WHERE execution_id=e.execution_id ORDER BY code)
    )
    FROM execution_stages
    WHERE execution_id=e.execution_id AND status='succeeded'
      AND stage=CASE WHEN e.kind='silver' THEN 'silver' ELSE 'gold' END
) END
"""


def summary(raw: str | None, status: str) -> Summary | None:
    if raw is None:
        return None
    result = Summary(**json.loads(raw))
    if status == "failed":
        result.alerts.insert(0, "failed")
    elif status == "interrupted":
        result.alerts.insert(0, "interrupted")
    if result.quarantine_rows and "high_quarantine" not in result.alerts:
        result.alerts.append("quarantine")
    return result


def _outlier(value: float, history: list[float]) -> bool:
    """Tukey's outer fence. Use observed rates instead of fixed business thresholds."""
    low, _, high = quantiles(history, n=4, method="inclusive")
    return value > high + 3 * (high - low)


def compare_stage(db: sqlite3.Connection, key: str, position: int) -> None:
    """Compare fresh work against the last 20 successful, similarly sized stages."""
    current = db.execute(
        """
        SELECT stage, input_rows, quarantine_rows, duration_seconds
        FROM execution_stages WHERE execution_id=? AND position=?
        AND reused=0 AND input_rows>0 AND status='succeeded'
    """,
        (key, position),
    ).fetchone()
    if current is None:
        return
    stage, rows, bad, seconds = current
    samples = db.execute(
        """
        SELECT input_rows, quarantine_rows, duration_seconds
        FROM execution_stages
        WHERE stage=? AND execution_id<>? AND status='succeeded' AND reused=0
          AND input_rows BETWEEN ? AND ? AND duration_seconds>0
        ORDER BY rowid DESC LIMIT 20
    """,
        (stage, key, rows / 2, rows * 2),
    ).fetchall()
    if len(samples) < 5:
        return
    codes: list[Alert] = []
    if _outlier(bad / rows, [q / n for n, q, _ in samples]):
        codes.append("high_quarantine")
    durations = [s / n for n, _, s in samples]
    if max(durations) > min(durations) and _outlier(seconds / rows, durations):
        codes.append("slow_processing")
    for code in codes:
        db.execute("INSERT OR IGNORE INTO execution_alerts VALUES(?,?)", (key, code))
        event("stage.alert", logging.WARNING, code=code)
