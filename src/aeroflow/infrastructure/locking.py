"""Local file locks released automatically on process exit."""

import os
import sys
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path


class LockBusy(RuntimeError):
    pass


@contextmanager
def file_lock(lock_path: Path, *, wait: bool = False) -> Iterator[None]:
    with lock_path.open("a+b") as lock:
        lock.seek(0, os.SEEK_END)

        if lock.tell() == 0:
            lock.write(b"0")
            lock.flush()

        lock.seek(0)

        if sys.platform == "win32":
            import msvcrt

            try:
                msvcrt.locking(
                    lock.fileno(), msvcrt.LK_LOCK if wait else msvcrt.LK_NBLCK, 1
                )
            except OSError as exc:
                raise LockBusy("Another operation is active") from exc
        else:
            import fcntl

            try:
                fcntl.flock(
                    lock.fileno(),
                    fcntl.LOCK_EX if wait else fcntl.LOCK_EX | fcntl.LOCK_NB,
                )
            except BlockingIOError as exc:
                raise LockBusy("Another operation is active") from exc
        try:
            yield
        finally:
            lock.seek(0)

            if sys.platform == "win32":
                msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                fcntl.flock(lock.fileno(), fcntl.LOCK_UN)
