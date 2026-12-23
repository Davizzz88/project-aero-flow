import logging
from collections import defaultdict, deque
from dataclasses import dataclass, field
from math import ceil
from pathlib import Path
from threading import Lock
from time import perf_counter

from starlette.concurrency import run_in_threadpool
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from aeroflow.infrastructure.observability import event, execution, log_root


@dataclass
class _Endpoint:
    requests: int = 0
    client_errors: int = 0
    server_errors: int = 0
    seconds: float = 0.0
    recent: deque[float] = field(default_factory=lambda: deque(maxlen=1024))


class HttpMetrics:
    """Lifetime counts and a bounded latency sample per method and route template."""

    def __init__(self) -> None:
        self._lock = Lock()
        self._endpoints: dict[tuple[str, str | None], _Endpoint] = defaultdict(
            _Endpoint
        )

    def record(
        self, method: str, route: str | None, status: int, duration: float
    ) -> None:
        with self._lock:
            endpoint = self._endpoints[method, route]
            endpoint.requests += 1
            endpoint.client_errors += int(400 <= status < 500)
            endpoint.server_errors += int(500 <= status < 600)
            endpoint.seconds += duration
            endpoint.recent.append(duration)

    def snapshot(self) -> list[dict[str, str | int | float | None]]:
        with self._lock:
            return [
                {
                    "method": method,
                    "route": route,
                    "requests": item.requests,
                    "4xx": item.client_errors,
                    "5xx": item.server_errors,
                    "avg_seconds": item.seconds / item.requests,
                    "p95_seconds": sorted(item.recent)[
                        ceil(0.95 * len(item.recent)) - 1
                    ],
                }
                for (method, route), item in self._endpoints.items()
            ]


class RequestLog:
    """Trace the full response, including requests rejected before routing."""

    def __init__(self, app: ASGIApp, metrics: HttpMetrics, root: Path | None):
        self.app = app
        self.metrics = metrics
        self.root = root

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        status = 500
        method = scope["method"]
        if method not in {"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"}:
            method = "OTHER"

        with log_root(self.root), execution(root=True, method=method) as execution_id:
            start = perf_counter()
            event("http.started", logging.DEBUG)

            async def respond(message: Message) -> None:
                nonlocal status
                if message["type"] == "http.response.start":
                    status = message["status"]
                    MutableHeaders(scope=message)["X-Execution-ID"] = execution_id
                await send(message)

            error_type = None
            try:
                await self.app(scope, receive, respond)
            except Exception as exc:
                error_type = type(exc).__name__
                raise
            finally:
                # A route template never includes a user's path or query string.
                route = getattr(scope.get("route"), "path", None)
                failed = status >= 500 or error_type is not None
                duration = perf_counter() - start
                self.metrics.record(method, route, status, duration)
                # File rotation may wait for another process. Keep the event loop free.
                await run_in_threadpool(
                    event,
                    "http.failed" if failed else "http.completed",
                    logging.ERROR if failed else logging.INFO,
                    route=route,
                    status_code=status,
                    error_type=error_type,
                    duration_seconds=round(duration, 6),
                )
