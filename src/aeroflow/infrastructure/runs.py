import logging
import os
import shutil
import sqlite3
import sys
import time
import uuid
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from datetime import UTC, datetime
from pathlib import Path

from aeroflow.infrastructure.observability import bind, event


def now() -> str:
    return datetime.now(UTC).isoformat()


@contextmanager
def exclusive_lock(bronze_dir: Path) -> Iterator[None]:
    """Refuse concurrent ingestion; the OS releases the lock on process exit."""
    lock_path = bronze_dir / ".ingestion.lock"

    with lock_path.open("a+b") as lock:
        lock.seek(0, os.SEEK_END)

        if lock.tell() == 0:
            lock.write(b"0")
            lock.flush()

        lock.seek(0)

        if sys.platform == "win32":
            import msvcrt

            try:
                msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError as exc:
                raise RuntimeError("Another ingestion is active") from exc
        else:
            import fcntl

            try:
                fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise RuntimeError("Another ingestion is active") from exc
        try:
            yield
        finally:
            lock.seek(0)

            if sys.platform == "win32":
                msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)


def open_journal(bronze_dir: Path) -> sqlite3.Connection:
    database = sqlite3.connect(bronze_dir / "ingestion_runs.sqlite3")
    database.execute("""CREATE TABLE IF NOT EXISTS runs (
        run_id TEXT PRIMARY KEY, started_at TEXT NOT NULL, finished_at TEXT,
        status TEXT NOT NULL, source_name TEXT NOT NULL, source_description TEXT NOT NULL,
        checksum TEXT, object_name TEXT, error_type TEXT
    )""")
    database.commit()

    return database


BRONZE_STAGE = ".ingest-stage-"
# Silver and Gold already use this prefix in their respective local journals.
BATCH_STAGE = ".silver-stage-"


def _remove_stage(root: Path, stage: Path) -> None:
    if (
        stage.is_symlink()
        or stage.is_junction()
        or stage.resolve().parent != root.resolve()
    ):
        raise ValueError("Unsafe staging directory")
    if stage.exists():
        shutil.rmtree(stage)


@contextmanager
def staging_directory(stage: Path) -> Iterator[None]:
    """Only clean up directories created here and not renamed during publication."""
    stage.mkdir()
    try:
        yield
    finally:
        _remove_stage(stage.parent, stage)


def publish_directory(stage: Path, destination: Path) -> None:
    """Retry brief Windows sharing failures, always using a single atomic rename."""
    delays = iter((0.05, 0.1, 0.2, 0.4, 0.8))

    while True:
        try:
            os.rename(stage, destination)
            return
        except PermissionError as exc:
            delay = next(delays, None)
            if (
                getattr(exc, "winerror", None) not in (5, 32)
                or delay is None
                or destination.exists()
            ):
                raise
            time.sleep(delay)


def recover_interrupted(
    database: sqlite3.Connection, bronze_dir: Path, *, stage_prefix: str = BRONZE_STAGE
) -> None:
    """Clean only recorded stages belonging to runs interrupted by process exit."""

    if stage_prefix not in (BRONZE_STAGE, BATCH_STAGE):
        raise ValueError("Invalid staging prefix")
    rows = database.execute(
        "SELECT run_id, status FROM runs WHERE status IN ('running', 'failed')"
    ).fetchall()

    for run_id, status in rows:
        if uuid.UUID(run_id).hex != run_id:
            raise ValueError("Invalid run identifier in journal")

        _remove_stage(bronze_dir, bronze_dir / f"{stage_prefix}{run_id}")

        if status == "running":
            database.execute(
                "UPDATE runs SET status = 'interrupted', finished_at = ? WHERE run_id = ?",
                (now(), run_id),
            )
            database.commit()
            event("run.interrupted", logging.WARNING, run_id=run_id)


def run_recorded(
    root: Path,
    source_name: str,
    description: str,
    operation: Callable[[Path], tuple[Path, str]],
    *,
    stage_prefix: str,
) -> Path:
    """Run under the local lock. The operation returns the output path and checksum."""
    root.mkdir(parents=True, exist_ok=True)

    with exclusive_lock(root), closing(open_journal(root)) as journal:
        recover_interrupted(journal, root, stage_prefix=stage_prefix)
        run_id = uuid.uuid4().hex
        journal.execute(
            "INSERT INTO runs (run_id, started_at, status, source_name, source_description) "
            "VALUES (?, ?, 'running', ?, ?)",
            (run_id, now(), source_name, description),
        )
        journal.commit()
        bind(run_id=run_id)
        event("run.started")

        try:
            result, checksum = operation(root / f"{stage_prefix}{run_id}")
        except Exception as exc:
            journal.execute(
                "UPDATE runs SET status = 'failed', finished_at = ?, error_type = ? WHERE run_id = ?",
                (now(), type(exc).__name__, run_id),
            )
            journal.commit()
            raise
        journal.execute(
            "UPDATE runs SET status = 'succeeded', finished_at = ?, checksum = ?, object_name = ? "
            "WHERE run_id = ?",
            (now(), checksum, result.name, run_id),
        )
        journal.commit()

        return result
