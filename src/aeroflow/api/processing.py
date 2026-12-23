import csv
import logging
import ntpath
import shutil
import tempfile
from pathlib import Path, PureWindowsPath
from typing import Annotated

from fastapi import APIRouter, HTTPException, UploadFile
from pydantic import BaseModel, ConfigDict, Field
from starlette.datastructures import Headers
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from aeroflow.infrastructure.catalog import Catalog, FileInfo, Job
from aeroflow.infrastructure.observability import event
from aeroflow.ingestion.local import ingest_local
from aeroflow.validation.silver import read_flight_header

FileId = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
JobId = Annotated[str, Field(pattern=r"^[0-9a-f]{32}$")]


class JobRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    file_ids: list[FileId] = Field(min_length=1, max_length=100)


class WriteLimits:
    """Bound the incoming stream before multipart parsing, even for chunked bodies."""

    def __init__(self, app: ASGIApp, max_upload_bytes: int):
        self.app = app
        self.max_upload_bytes = max_upload_bytes

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["method"] != "POST":
            await self.app(scope, receive, send)
            return

        headers = Headers(scope=scope)

        if headers.get("sec-fetch-site") in {"cross-site", "same-site"}:
            await JSONResponse({"detail": "Cross-origin write denied"}, 403)(
                scope, receive, send
            )
            return

        remaining = 65536

        if scope["path"].rstrip("/").endswith("/files"):
            remaining += self.max_upload_bytes

        async def limited_receive() -> Message:
            nonlocal remaining
            message = await receive()
            remaining -= len(message.get("body", b""))

            if remaining < 0:
                raise HTTPException(413, "Request body too large")

            return message

        await self.app(scope, limited_receive, send)


def _ingest(file: UploadFile, catalog: Catalog, limit: int) -> FileInfo:
    name = file.filename or ""
    if (
        not name.lower().endswith(".csv")
        or len(name) > 200
        or PureWindowsPath(name).name != name
        or ntpath.isreserved(name)
        or any(c in '<>:"/\\|?*' or ord(c) < 32 for c in name)
    ):
        raise HTTPException(422, "Expected a plain CSV filename")

    if file.size is None or file.size > limit:
        raise HTTPException(413, "File exceeds upload limit")

    with tempfile.TemporaryDirectory() as directory:
        source = Path(directory) / name

        with source.open("xb") as output:
            shutil.copyfileobj(file.file, output, length=1024 * 1024)
        try:
            with source.open(encoding="utf-8-sig", newline="") as stream:
                reader = csv.reader(stream, strict=True)
                read_flight_header(reader)

                if not next(reader, None):
                    raise ValueError("Missing data")

        except (ValueError, csv.Error) as exc:
            raise HTTPException(
                422, "Expected a UTF-8 flight CSV with required columns and data"
            ) from exc

        try:
            with catalog.operations.track("upload", 1):
                bronze = ingest_local(
                    source, catalog.root / "bronze", f"HTTP upload: {name}"
                )
                return catalog.register_file(bronze)

        except RuntimeError as exc:
            raise HTTPException(
                409, "Bronze ingestion is busy. Retry the upload."
            ) from exc

        except (ValueError, OSError) as exc:
            raise HTTPException(503, "Could not publish the Bronze object") from exc


def processing_router(catalog: Catalog, limit: int, *, prefix: str) -> APIRouter:
    router = APIRouter(prefix=prefix, tags=["Processing"])

    @router.post("/files", responses={413: {"description": "Upload too large"}})
    def upload(file: UploadFile) -> FileInfo:
        """Receive one CSV. Identical content reuses the original file ID and metadata."""
        info = _ingest(file, catalog, limit)
        event("file.uploaded", file_id=info.file_id, size_bytes=info.size_bytes)
        return info

    @router.get("/files")
    def files() -> list[FileInfo]:
        return catalog.files()

    @router.get("/files/{file_id}")
    def file_details(file_id: FileId) -> FileInfo:
        matches = catalog.files(file_id)

        if not matches:
            raise HTTPException(404, "Unknown file ID")

        return matches[0]

    @router.post("/jobs", status_code=202)
    def submit(request: JobRequest) -> Job:
        """Queue a selection of Bronze files in the supplied order."""
        try:
            job = catalog.enqueue(request.file_ids)
        except KeyError as exc:
            raise HTTPException(404, "Unknown file ID") from exc
        event("job.queued", job_id=job.job_id, sources=len(job.file_ids))
        return job

    @router.get("/jobs")
    def jobs() -> list[Job]:
        return catalog.jobs()

    @router.get("/jobs/{job_id}")
    def job_details(job_id: JobId) -> Job:
        matches = catalog.jobs(job_id)

        if not matches:
            raise HTTPException(404, "Unknown job ID")

        event(
            "job.status",
            logging.DEBUG,
            job_id=job_id,
            status=matches[0].status,
            batch_id=matches[0].batch_id,
        )
        return matches[0]

    return router
