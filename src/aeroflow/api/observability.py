import logging
from time import perf_counter

from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from aeroflow.infrastructure.observability import event, execution


class RequestLog:
    """Trace the full response, including requests rejected before routing."""

    def __init__(self, app: ASGIApp):
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        status = 500
        method = scope["method"]
        if method not in {"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"}:
            method = "OTHER"

        with execution(root=True, method=method) as execution_id:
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
                event(
                    "http.failed" if failed else "http.completed",
                    logging.ERROR if failed else logging.INFO,
                    route=route,
                    status_code=status,
                    error_type=error_type,
                    duration_seconds=round(perf_counter() - start, 6),
                )
