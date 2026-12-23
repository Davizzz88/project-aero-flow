"""Persistent registry for one local data root. Artifact paths are derived from IDs."""

import json
import re
import sqlite3
import uuid
from collections.abc import Iterator, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from aeroflow.contract_versions import CURRENT_GOLD_VERSION
from aeroflow.infrastructure.diagnostics import SUMMARY_SQL, Summary, summary
from aeroflow.infrastructure.observability import now
from aeroflow.infrastructure.operations import (
    PROGRESS_SQL,
    SCHEMA,
    Operations,
    Progress,
    Recording,
    interrupt,
)

DIGEST = re.compile("[0-9a-f]{64}")


@dataclass(frozen=True)
class FileInfo:
    file_id: str
    filename: str
    size_bytes: int
    ingested_at: str


@dataclass(frozen=True)
class Job:
    job_id: str
    file_ids: list[str]
    created_at: str
    status: Literal["pending", "running", "completed", "failed", "interrupted"] = (
        "pending"
    )
    current_stage: Literal["silver", "gold"] | None = None
    started_at: str | None = None
    finished_at: str | None = None
    batch_id: str | None = None
    error: str | None = None
    execution_id: str | None = None
    progress: Progress | None = None
    summary: Summary | None = None


class Catalog:
    def __init__(self, root: Path):
        self.root = root.absolute()
        self.root.mkdir(parents=True, exist_ok=True)
        with self._connect() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS files (
                    file_id TEXT PRIMARY KEY, filename TEXT NOT NULL,
                    size_bytes INTEGER NOT NULL, ingested_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS batches (
                    batch_id TEXT PRIMARY KEY, gold_version TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS jobs (
                    job_id TEXT PRIMARY KEY, status TEXT NOT NULL,
                    current_stage TEXT, created_at TEXT NOT NULL,
                    started_at TEXT, finished_at TEXT,
                    batch_id TEXT REFERENCES batches, error TEXT
                );
                CREATE TABLE IF NOT EXISTS job_files (
                    job_id TEXT REFERENCES jobs, position INTEGER NOT NULL,
                    file_id TEXT NOT NULL REFERENCES files, PRIMARY KEY (job_id, position)
                );
                CREATE INDEX IF NOT EXISTS queue ON jobs(status, created_at);
            """)
            db.executescript(SCHEMA)
        self.operations = Operations(self.root, self._connect)

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        with closing(sqlite3.connect(self.root / "catalog.sqlite3")) as db, db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys = ON")
            yield db

    def bronze_path(self, file_id: str) -> Path:
        if not DIGEST.fullmatch(file_id):
            raise ValueError("Invalid file ID")

        return self.root / "bronze" / f"{file_id}.raw"

    def register_file(self, bronze: Path) -> FileInfo:
        """Index a Bronze object after successful publication or verification."""
        if bronze.absolute() != self.bronze_path(bronze.stem):
            raise ValueError("Unexpected Bronze path")

        metadata = json.loads(bronze.with_suffix(".json").read_bytes())
        info = FileInfo(
            bronze.stem,
            metadata["original_filename"],
            metadata["size_bytes"],
            metadata["ingested_at_utc"],
        )

        with self._connect() as db:
            db.execute(
                "INSERT OR IGNORE INTO files VALUES (?, ?, ?, ?)",
                (info.file_id, info.filename, info.size_bytes, info.ingested_at),
            )

        return info

    def files(self, file_id: str | None = None) -> list[FileInfo]:
        with self._connect() as db:
            rows = db.execute(
                "SELECT * FROM files WHERE ? IS NULL OR file_id=? ORDER BY ingested_at, file_id",
                (file_id, file_id),
            )

            return [FileInfo(**row) for row in rows]

    def batches(self) -> dict[str, Path]:
        with self._connect() as db:
            rows = db.execute(
                "SELECT batch_id FROM batches WHERE gold_version=? ORDER BY rowid",
                (CURRENT_GOLD_VERSION,),
            )

            return {
                key: self.root / "gold" / f"{key}-v{CURRENT_GOLD_VERSION}"
                for (key,) in rows
                if DIGEST.fullmatch(key)
            }

    def register_batch(
        self,
        gold: Path,
        job_id: str | None = None,
        *,
        recording: Recording | None = None,
    ) -> None:
        """Commit publication and optional job completion in a single transaction."""
        key = gold.name.removesuffix(f"-v{CURRENT_GOLD_VERSION}")
        expected = self.root / "gold" / f"{key}-v{CURRENT_GOLD_VERSION}"

        if not DIGEST.fullmatch(key) or gold.absolute() != expected:
            raise ValueError("Unexpected Gold path")

        with self._connect() as db:
            db.execute(
                "INSERT OR IGNORE INTO batches VALUES (?, ?)",
                (key, CURRENT_GOLD_VERSION),
            )
            if job_id:
                db.execute(
                    """UPDATE jobs SET status='completed', batch_id=?, finished_at=?,
                              current_stage=NULL WHERE job_id=? AND status='running'""",
                    (key, now(), job_id),
                )
            if recording:
                recording.finish(db, batch_id=key)
        if recording:
            recording.published = True

    def enqueue(self, file_ids: Sequence[str]) -> Job:
        if not file_ids:
            raise ValueError("Select at least one file")

        job = Job(uuid.uuid4().hex, list(file_ids), now())

        with self._connect() as db:
            db.execute(
                "INSERT INTO jobs(job_id, status, created_at) VALUES (?, 'pending', ?)",
                (job.job_id, job.created_at),
            )
            try:
                db.executemany(
                    "INSERT INTO job_files VALUES (?, ?, ?)",
                    [(job.job_id, i, key) for i, key in enumerate(file_ids)],
                )
            except sqlite3.IntegrityError as exc:
                raise KeyError("Unknown file ID") from exc

        return job

    def jobs(self, job_id: str | None = None) -> list[Job]:
        with self._connect() as db:
            condition = "WHERE jobs.job_id=?" if job_id is not None else ""
            rows = db.execute(
                f"""
                SELECT jobs.*, e.execution_id, {SUMMARY_SQL} AS summary, CASE WHEN e.execution_id IS NOT NULL
                  THEN ({PROGRESS_SQL}) END AS progress, (
                    SELECT json_group_array(file_id) FROM (
                        SELECT file_id FROM job_files WHERE job_id=jobs.job_id ORDER BY position
                    )
                ) AS file_ids
                FROM jobs LEFT JOIN executions e ON e.job_id=jobs.job_id
                {condition}
                ORDER BY created_at DESC, jobs.rowid DESC
            """,
                (job_id,) if job_id is not None else (),
            )

            return [
                Job(
                    **{
                        **row,
                        "file_ids": json.loads(row["file_ids"]),
                        "summary": summary(row["summary"], row["status"]),
                        "progress": Progress(**json.loads(row["progress"]))
                        if row["progress"]
                        else None,
                    }
                )
                for row in rows
            ]

    def recover(self) -> list[str]:
        """Only the owner of the worker lock can declare running jobs interrupted."""
        self.operations.recover()
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            active = db.execute("""SELECT execution_id FROM executions
                                   WHERE job_id IS NOT NULL AND status='running'""").fetchall()
            for (key,) in active:
                interrupt(db, key)
            rows = db.execute(
                """UPDATE jobs SET status='interrupted', finished_at=?,
                       error='Worker stopped before completion' WHERE status='running'
                       RETURNING job_id""",
                (now(),),
            )
            return [row[0] for row in rows]

    def claim(self) -> Job | None:
        with self._connect() as db:
            # Avoid taking a SQLite write lock every time an idle worker checks the queue.
            if not db.execute(
                "SELECT 1 FROM jobs WHERE status='pending' LIMIT 1"
            ).fetchone():
                return None

            row = db.execute(
                """
                UPDATE jobs SET status='running', started_at=?, current_stage='silver'
                WHERE rowid=(SELECT rowid FROM jobs WHERE status='pending'
                             ORDER BY created_at, rowid LIMIT 1) RETURNING job_id
            """,
                (now(),),
            ).fetchone()
        return self.jobs(row[0])[0] if row else None

    def starting_gold(self, job_id: str) -> None:
        with self._connect() as db:
            db.execute("UPDATE jobs SET current_stage='gold' WHERE job_id=?", (job_id,))

    def fail(self, job_id: str, error: str) -> None:
        with self._connect() as db:
            db.execute(
                """UPDATE jobs SET status='failed', finished_at=?, error=?
                       WHERE job_id=? AND status='running'""",
                (now(), error, job_id),
            )
