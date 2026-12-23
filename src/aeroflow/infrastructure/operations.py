"""Operational history in the data root's existing SQLite catalog."""

import logging
import sqlite3
import uuid
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager, nullcontext, suppress
from contextvars import ContextVar
from dataclasses import asdict, dataclass, field
from pathlib import Path
from time import perf_counter
from typing import Literal

from aeroflow.infrastructure.diagnostics import SUMMARY_SQL, compare_stage, summary
from aeroflow.infrastructure.locking import LockBusy, file_lock
from aeroflow.infrastructure.observability import (
    current_fields,
    event,
    execution,
    log_root,
    now,
    operation,
)

SCHEMA = """
CREATE TABLE IF NOT EXISTS executions (
    execution_id TEXT PRIMARY KEY, kind TEXT NOT NULL, job_id TEXT UNIQUE REFERENCES jobs,
    total_sources INTEGER NOT NULL, status TEXT NOT NULL, started_at TEXT NOT NULL,
    finished_at TEXT, duration_seconds REAL, batch_id TEXT, error_type TEXT
);
CREATE INDEX IF NOT EXISTS active_executions ON executions(status);
CREATE TABLE IF NOT EXISTS execution_stages (
    execution_id TEXT REFERENCES executions, position INTEGER NOT NULL, stage TEXT NOT NULL,
    status TEXT NOT NULL, run_id TEXT, file_id TEXT, batch_id TEXT, duration_seconds REAL,
    input_bytes INTEGER, input_rows INTEGER, quarantine_rows INTEGER, retained_rows INTEGER,
    excluded_exact_duplicates INTEGER, reused INTEGER, error_type TEXT,
    PRIMARY KEY (execution_id, position)
);
CREATE INDEX IF NOT EXISTS fresh_stages ON execution_stages(stage)
    WHERE status='succeeded' AND reused=0;
CREATE TABLE IF NOT EXISTS execution_alerts (
    execution_id TEXT REFERENCES executions, code TEXT NOT NULL,
    PRIMARY KEY (execution_id, code)
);
"""


@dataclass(frozen=True)
class Progress:
    total_sources: int
    completed_sources: int
    current_source: int | None
    processed_rows: int
    quarantine_rows: int
    reused_rows: int
    gold_processed_rows: int
    elapsed_seconds: float | None


# One indexed lookup per execution, including the current partial stage.
PROGRESS_SQL = """
    SELECT json_object(
        'total_sources', e.total_sources,
        'completed_sources', count(*) FILTER (WHERE stage='silver' AND status='succeeded'),
        'current_source', max(CASE WHEN stage='silver' AND status='running' THEN position END),
        'processed_rows', coalesce(sum(input_rows) FILTER (WHERE stage='silver' AND reused IS NOT 1),0),
        'quarantine_rows', coalesce(sum(quarantine_rows) FILTER (WHERE stage='silver' AND reused IS NOT 1),0),
        'reused_rows', coalesce(sum(input_rows) FILTER (WHERE stage='silver' AND reused=1),0),
        'gold_processed_rows', coalesce(sum(input_rows) FILTER (WHERE stage='gold' AND reused IS NOT 1),0),
        'elapsed_seconds', CASE WHEN e.status='running'
            THEN max(0.0, (julianday('now') - julianday(e.started_at))*86400)
            ELSE e.duration_seconds END
    ) FROM execution_stages WHERE execution_id=e.execution_id
"""

type Connect = Callable[[], AbstractContextManager[sqlite3.Connection]]
type Kind = Literal["pipeline", "job", "upload", "bronze", "silver", "gold"]


def _status(error: BaseException | None) -> str:
    if error is None:
        return "succeeded"
    return "failed" if isinstance(error, Exception) else "interrupted"


@dataclass
class Recording:
    connect: Connect
    execution_id: str
    started: float = field(default_factory=lambda: perf_counter())
    position: int = 0
    next_update: float = 0
    published: bool = False

    def finish(
        self,
        db: sqlite3.Connection,
        *,
        batch_id: str | None = None,
        error: BaseException | None = None,
    ) -> None:
        db.execute(
            """UPDATE executions SET status=?, finished_at=?, duration_seconds=?,
                     batch_id=?, error_type=? WHERE execution_id=?""",
            (
                _status(error),
                now(),
                perf_counter() - self.started,
                batch_id,
                type(error).__name__ if error else None,
                self.execution_id,
            ),
        )

    def finish_stage(self, started: float, error: BaseException | None) -> None:
        fields = current_fields()
        with self.connect() as db:
            db.execute(
                """UPDATE execution_stages SET status=?, duration_seconds=?, run_id=?,
                file_id=?,batch_id=?,input_bytes=?,input_rows=coalesce(?,input_rows),
                quarantine_rows=coalesce(?,quarantine_rows),retained_rows=?,
                excluded_exact_duplicates=?,reused=?,error_type=?
                WHERE execution_id=? AND position=?""",
                (
                    _status(error),
                    perf_counter() - started,
                    fields.get("run_id"),
                    fields.get("file_id"),
                    fields.get("batch_id"),
                    fields.get("input_bytes"),
                    fields.get("input_rows"),
                    fields.get("quarantine_rows"),
                    fields.get("retained_rows"),
                    fields.get("excluded_exact_duplicates"),
                    fields.get("reused"),
                    type(error).__name__ if error else None,
                    self.execution_id,
                    self.position,
                ),
            )
            if error is None and fields.get("input_rows") and not fields.get("reused"):
                compare_stage(db, self.execution_id, self.position)


_active: ContextVar[Recording | None] = ContextVar("recording", default=None)


@contextmanager
def stage(name: Literal["bronze", "silver", "gold"]) -> Iterator[None]:
    """Keep stage boundaries identical for logging and persisted timings."""
    with operation(name, stage=name):
        record = _active.get()
        if record is None:
            yield
            return
        record.position += 1
        record.next_update = 0
        with record.connect() as db:
            db.execute(
                """INSERT INTO execution_stages(execution_id,position,stage,status)
                          VALUES (?,?,?,'running')""",
                (record.execution_id, record.position, name),
            )
        started = perf_counter()
        try:
            yield
        except BaseException as exc:
            record.finish_stage(started, exc)
            raise
        else:
            record.finish_stage(started, None)


def checkpoint(
    rows: int | None = None,
    quarantined: int | None = None,
    *,
    run_id: str | None = None,
) -> None:
    """Link the layer journal immediately. Throttle subsequent buffer flushes."""
    record = _active.get()
    if record is None or (run_id is None and perf_counter() < record.next_update):
        return
    fields = current_fields()
    with record.connect() as db:
        db.execute(
            """UPDATE execution_stages SET input_rows=?, quarantine_rows=?,
                    run_id=coalesce(?,run_id), file_id=?, batch_id=?
                    WHERE execution_id=? AND position=?""",
            (
                rows,
                quarantined,
                run_id,
                fields.get("file_id"),
                fields.get("batch_id"),
                record.execution_id,
                record.position,
            ),
        )
    if run_id is None:
        record.next_update = perf_counter() + 1
        event(
            "stage.progress",
            logging.DEBUG,
            input_rows=rows,
            quarantine_rows=quarantined,
        )


def interrupt(db: sqlite3.Connection, execution_id: str) -> None:
    db.execute(
        """UPDATE execution_stages SET status='interrupted'
                  WHERE execution_id=? AND status='running'""",
        (execution_id,),
    )
    db.execute(
        """UPDATE executions SET status='interrupted',finished_at=?
                  WHERE execution_id=? AND status='running'""",
        (now(), execution_id),
    )


@contextmanager
def _lease(root: Path, key: str) -> Iterator[None]:
    path = root / f".aeroflow-{uuid.UUID(key).hex}.lock"
    acquired = False
    try:
        with file_lock(path):
            acquired = True
            yield
    finally:
        if acquired:
            with suppress(OSError):
                path.unlink(missing_ok=True)


class Operations:
    def __init__(self, root: Path, connect: Connect):
        self.root = root
        self.connect = connect

    def recover(self) -> None:
        """The worker owns job recovery. Other processes may still be publishing."""
        with self.connect() as db:
            keys = db.execute("""SELECT execution_id FROM executions
                                  WHERE status='running' AND job_id IS NULL""").fetchall()
        for (key,) in keys:
            try:
                with _lease(self.root, key), self.connect() as db:
                    interrupt(db, key)
            except LockBusy:
                continue

    @contextmanager
    def track(
        self, kind: Kind, total_sources: int, job_id: str | None = None
    ) -> Iterator[Recording]:
        self.recover()
        # A worker holds the data root lock for the entire lifetime of its jobs.
        with (
            log_root(self.root),
            execution(sources=total_sources) as key,
            nullcontext() if job_id else _lease(self.root, key),
        ):
            record = Recording(self.connect, key)
            with self.connect() as db:
                db.execute(
                    """INSERT INTO executions
                  (execution_id,kind,job_id,total_sources,status,started_at)
                  VALUES (?,?,?,?,'running',?)""",
                    (key, kind, job_id, total_sources, now()),
                )
            token = _active.set(record)
            try:
                yield record
            except BaseException as exc:
                with self.connect() as db:
                    record.finish(db, error=exc)
                raise
            else:
                if not record.published:
                    with self.connect() as db:
                        record.finish(db)
                self._report(key)
            finally:
                _active.reset(token)

    def _report(self, key: str) -> None:
        # Reading a report after publication must never turn success into failure.
        try:
            with self.connect() as db:
                row = db.execute(
                    f"SELECT {SUMMARY_SQL} FROM executions e WHERE execution_id=?",
                    (key,),
                ).fetchone()
            totals = summary(row[0], "succeeded") if row else None
            if totals:
                event("execution.summary", **asdict(totals))
        except sqlite3.Error:
            event("summary.unavailable", logging.WARNING)

    def history(
        self, *, limit: int = 50, offset: int = 0, execution_id: str | None = None
    ) -> list[dict[str, object]]:
        if not 1 <= limit <= 1000:
            raise ValueError("Limit must be between 1 and 1000")
        if not 0 <= offset <= 2**63 - 1:
            raise ValueError("Offset must be a nonnegative 64-bit integer")
        with self.connect() as db:
            return self._history(db, execution_id, limit, offset)

    @staticmethod
    def _history(
        db: sqlite3.Connection, key: str | None, limit: int, offset: int
    ) -> list[dict[str, object]]:
        where = "WHERE e.execution_id=:key" if key is not None else ""
        rows = db.execute(
            f"""SELECT e.*, {SUMMARY_SQL} AS summary FROM executions e
                        {where} ORDER BY e.rowid DESC LIMIT :limit OFFSET :offset""",
            {"key": key, "limit": limit, "offset": offset},
        )
        result = []
        for row in rows:
            totals = summary(row["summary"], row["status"])
            result.append({**row, "summary": asdict(totals) if totals else None})
        return result

    def detail(self, execution_id: str) -> dict[str, object] | None:
        with self.connect() as db:
            db.execute("BEGIN")
            matches = self._history(db, execution_id, 1, 0)
            if not matches:
                return None
            return {**matches[0], "stages": self._stages(db, execution_id)}

    def stages(self, execution_id: str) -> list[dict[str, object]]:
        with self.connect() as db:
            return self._stages(db, execution_id)

    @staticmethod
    def _stages(db: sqlite3.Connection, execution_id: str) -> list[dict[str, object]]:
        return [
            dict(row)
            for row in db.execute(
                """SELECT * FROM execution_stages
                     WHERE execution_id=? ORDER BY position""",
                (execution_id,),
            )
        ]

    def metrics(self) -> dict[str, list[dict[str, object]]]:
        """Aggregate by layer so Silver and Gold never double-count the same rows."""
        with self.connect() as db:
            db.execute("BEGIN")
            executions = db.execute("""SELECT kind,status,count(*) AS executions,
                avg(duration_seconds) AS avg_duration_seconds
                FROM executions GROUP BY kind,status ORDER BY kind,status""")
            queue = db.execute("""SELECT status,count(*) AS jobs,
                avg(max(0,(julianday(started_at)-julianday(created_at))*86400)) AS avg_wait_seconds,
                avg(CASE WHEN status IN ('completed','failed') THEN
                    max(0,(julianday(finished_at)-julianday(started_at))*86400) END) AS avg_duration_seconds
                FROM jobs GROUP BY status ORDER BY status""")
            stages = db.execute("""SELECT stage,status,reused,count(*) AS attempts,
                avg(duration_seconds) AS avg_duration_seconds, sum(input_bytes) AS input_bytes,
                sum(input_rows) AS input_rows, sum(quarantine_rows) AS quarantine_rows,
                sum(input_rows - quarantine_rows) AS accepted_rows,
                sum(retained_rows) AS retained_rows, sum(excluded_exact_duplicates) AS excluded_exact_duplicates,
                CASE WHEN status='succeeded' AND reused=0 THEN
                    sum(input_rows)/nullif(sum(duration_seconds),0) END AS rows_per_second,
                CASE WHEN status='succeeded' THEN
                    1.0*sum(quarantine_rows)/nullif(sum(input_rows),0) END AS quarantine_rate
                FROM execution_stages GROUP BY stage,status,reused ORDER BY stage,status,reused""")
            return {
                name: [dict(row) for row in rows]
                for name, rows in (
                    ("executions", executions),
                    ("queue", queue),
                    ("stages", stages),
                )
            }
