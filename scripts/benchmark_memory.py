"""Sample the resident process tree during a named benchmark phase."""

from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Event
from time import perf_counter

import psutil

INTERVAL = 0.1


@contextmanager
def measure(*, children: bool = False) -> Iterator[dict[str, float]]:
    proc = psutil.Process()
    stop = Event()
    stats: dict[str, float] = {"peak_bytes": 0, "peak_parent_bytes": 0, "samples": 0}
    started = perf_counter()

    def sample() -> None:
        parent = proc.memory_info().rss
        total = parent
        live = 0
        if children:
            for worker in proc.children(recursive=True):
                try:
                    total += worker.memory_info().rss
                    live += 1
                except psutil.NoSuchProcess:
                    continue
        stats["samples"] += 1
        stats["peak_parent_bytes"] = max(stats["peak_parent_bytes"], parent)
        if total > stats["peak_bytes"]:
            stats.update(
                peak_bytes=total,
                peak_seconds=perf_counter() - started,
                children_at_peak=live,
            )

    def watch() -> None:
        while not stop.wait(INTERVAL):
            sample()

    with ThreadPoolExecutor(1) as pool:
        sample()
        observer = pool.submit(watch)
        try:
            yield stats
        finally:
            stop.set()
            observer.result()
            sample()
            stats["wall_seconds"] = perf_counter() - started


if __name__ == "__main__":
    import argparse
    from pathlib import Path

    from scripts.benchmark_year import queries, save

    parser = argparse.ArgumentParser(
        description="Profile queries on a published Gold batch."
    )
    parser.add_argument("--batch", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--repeat", type=int, default=5)
    args = parser.parse_args()
    if args.repeat < 1 or args.output.exists():
        parser.error("Use a positive repeat count and a new output file")
    with measure() as memory:
        results = queries(args.batch, args.repeat)
    save(args.output, {"batch": args.batch.name, "memory": memory, "queries": results})
    print(memory)
