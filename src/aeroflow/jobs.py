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
from aeroflow.infrastructure.runs import exclusive_lock
from aeroflow.ingestion.bronze import verify_bronze
from aeroflow.pipeline import process_bronze

logger = logging.getLogger(__name__)


def index_existing(catalog: Catalog) -> None:
    """Recover published artifacts from before catalog creation or a failed registration."""
    known_files = {item.file_id for item in catalog.files()}
    for path in (catalog.root / "bronze").glob("*.raw"):
        if path.stem in known_files or not DIGEST.fullmatch(path.stem):
            continue
        try:
            verify_bronze(path)
            catalog.register_file(path)
        except OSError, ValueError, KeyError, TypeError:
            logger.warning(
                "Skipping invalid Bronze object %s", path.name, exc_info=True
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
        ):
            logger.warning("Skipping invalid Gold batch %s", path.name, exc_info=True)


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
        result = process_bronze(
            [catalog.bronze_path(key) for key in job.file_ids],
            catalog.root,
            starting_gold=lambda: catalog.starting_gold(job.job_id),
        )
        catalog.register_batch(result.gold, job.job_id)
    except Exception as exc:
        # A failed batch must not stop subsequent jobs or expose local paths.
        logger.exception("Job %s failed", job.job_id)
        catalog.fail(job.job_id, _failure_message(exc))


def _run(catalog: Catalog, stop: Event) -> None:
    while not stop.is_set():
        try:
            job = catalog.claim()
            if job:
                _execute(catalog, job)
                continue
        except sqlite3.Error:
            logger.exception("Queue access failed")
        stop.wait(0.25)


@contextmanager
def worker(catalog: Catalog) -> Iterator[None]:
    """Hold the OS lock through shutdown. Finish active work and leave queued jobs pending."""
    with exclusive_lock(catalog.root):
        catalog.recover()
        index_existing(catalog)
        stop = Event()
        thread = Thread(target=_run, args=(catalog, stop), name="aeroflow-worker")
        thread.start()
        try:
            yield
        finally:
            stop.set()
            thread.join()
