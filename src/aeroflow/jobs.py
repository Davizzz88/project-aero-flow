"""Local, single-worker execution of persistent processing requests."""

import csv
import logging
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from threading import Event, Thread

import pyarrow as pa

from aeroflow.contract_versions import CURRENT_GOLD_VERSION
from aeroflow.gold.prepare import verify_gold
from aeroflow.infrastructure.catalog import DIGEST, Catalog, Job
from aeroflow.infrastructure.observability import bind, event, log_root, operation
from aeroflow.infrastructure.runs import exclusive_lock
from aeroflow.ingestion.bronze import verify_bronze
from aeroflow.pipeline import process_bronze


def index_existing(catalog: Catalog) -> None:
    """Recover published artifacts from before catalog creation or a failed registration."""
    known_files = {item.file_id for item in catalog.files()}
    for path in (catalog.root / "bronze").glob("*.raw"):
        if path.stem in known_files or not DIGEST.fullmatch(path.stem):
            continue
        try:
            verify_bronze(path)
            catalog.register_file(path)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            event(
                "bronze.index_failed",
                logging.WARNING,
                file_id=path.stem,
                error_type=type(exc).__name__,
            )

    known_batches = catalog.batches()
    suffix = f"-v{CURRENT_GOLD_VERSION}"
    for path in (catalog.root / "gold").glob(f"*{suffix}"):
        key = path.name.removesuffix(suffix)
        if key in known_batches or not DIGEST.fullmatch(key):
            continue
        try:
            verify_gold(path, key)
            catalog.register_batch(path)
        except (
            OSError,
            ValueError,
            KeyError,
            TypeError,
            AttributeError,
            pa.ArrowException,
        ) as exc:
            event(
                "gold.index_failed",
                logging.WARNING,
                batch_id=key,
                error_type=type(exc).__name__,
            )


def _failure_message(exc: Exception) -> str:
    if isinstance(exc, (csv.Error, UnicodeError)):
        return "Invalid CSV. Check quoting and UTF-8 encoding."
    if isinstance(exc, ValueError):
        return "Validation failed. Check file integrity and matching columns across sources."
    if isinstance(exc, (OSError, sqlite3.Error)):
        return "Storage unavailable. Check files, permissions and free space."
    return "Processing failed. Check the server log for this job ID."


def _execute(catalog: Catalog, job: Job) -> None:
    try:
        with (
            log_root(catalog.root),
            operation("job", root=True, job_id=job.job_id, sources=len(job.file_ids)),
        ):
            with catalog.operations.track(
                "job", len(job.file_ids), job.job_id
            ) as recording:
                result = process_bronze(
                    [catalog.bronze_path(key) for key in job.file_ids],
                    catalog.root,
                    starting_gold=lambda: catalog.starting_gold(job.job_id),
                )
                catalog.register_batch(result.gold, job.job_id, recording=recording)
            bind(batch_id=result.batch_id)
    except Exception as exc:  # noqa: BLE001 - isolate each job from the rest of the queue
        catalog.fail(job.job_id, _failure_message(exc))


def _run(catalog: Catalog, stop: Event) -> None:
    while not stop.is_set():
        try:
            job = catalog.claim()
            if job:
                _execute(catalog, job)
                continue
        except sqlite3.Error as exc:
            with log_root(catalog.root):
                event("queue.failed", logging.ERROR, error_type=type(exc).__name__)
        stop.wait(0.25)


@contextmanager
def worker(catalog: Catalog) -> Iterator[None]:
    """Hold the OS lock through shutdown. Finish active work and leave queued jobs pending."""
    with exclusive_lock(catalog.root):
        with log_root(catalog.root), operation("worker.recovery", root=True):
            for job_id in catalog.recover():
                event("job.interrupted", logging.WARNING, job_id=job_id)
            index_existing(catalog)
        stop = Event()
        thread = Thread(target=_run, args=(catalog, stop), name="aeroflow-worker")
        thread.start()
        try:
            yield
        finally:
            stop.set()
            thread.join()
