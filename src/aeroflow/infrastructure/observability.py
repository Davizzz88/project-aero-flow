"""Correlate local operations without changing the host application's logging."""

import json
import logging
import os
import sys
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime
from time import perf_counter

type Field = str | int | float | None
_context: ContextVar[dict[str, Field] | None] = ContextVar(
    "aeroflow_context", default=None
)


class _Stderr(logging.Handler):
    def emit(self, record: logging.LogRecord) -> None:
        try:
            if sys.stderr is not None:
                sys.stderr.write(record.getMessage() + "\n")
                sys.stderr.flush()
        except OSError, ValueError:
            # A closed diagnostic stream must not invalidate published data.
            pass


_logger = logging.getLogger("aeroflow.events")
_logger.setLevel(logging.DEBUG)
_logger.propagate = False
if not _logger.handlers:
    _logger.addHandler(_Stderr())


def log_level() -> int | None:
    """An unset or invalid level preserves the CLI's human-readable diagnostics."""
    name = os.getenv("AEROFLOW_LOG_LEVEL", "").upper()
    if name in {"DEBUG", "INFO", "WARNING", "ERROR"}:
        return logging.getLevelNamesMapping()[name]
    return None


def bind(**fields: Field) -> None:
    """Add verified identifiers and counters to the current operation only."""
    current = _context.get()
    if current is not None:
        _context.set({**current, **fields})


def event(name: str, level: int = logging.INFO, **fields: Field) -> None:
    """Only pass controlled metadata. Never serialize inputs or exception text."""
    current = _context.get() or {"execution_id": uuid.uuid4().hex}
    threshold = log_level()
    if threshold is None and "command" in current:
        return
    if level < (threshold or logging.WARNING):
        return

    payload = {
        "timestamp": datetime.now(UTC).isoformat(),
        "level": logging.getLevelName(level),
        "event": name,
        **current,
        **fields,
    }
    _logger.log(level, json.dumps(payload, allow_nan=False, separators=(",", ":")))


@contextmanager
def execution(*, root: bool = False, **fields: Field) -> Iterator[str]:
    """Start a fresh execution at a boundary and inherit its ID in nested stages."""
    parent = {} if root else _context.get() or {}
    execution_id = str(parent.get("execution_id") or uuid.uuid4().hex)
    token = _context.set({**parent, "execution_id": execution_id, **fields})
    try:
        yield execution_id
    finally:
        _context.reset(token)


@contextmanager
def operation(name: str, *, root: bool = False, **fields: Field) -> Iterator[None]:
    with execution(root=root, **fields):
        start = perf_counter()
        try:
            event(f"{name}.started")
            yield
        except KeyboardInterrupt:
            event(f"{name}.interrupted", logging.WARNING)
            raise
        except (Exception, SystemExit) as exc:
            event(
                f"{name}.failed",
                logging.ERROR,
                error_type=type(exc).__name__,
                duration_seconds=round(perf_counter() - start, 6),
            )
            raise
        else:
            event(
                f"{name}.completed", duration_seconds=round(perf_counter() - start, 6)
            )
