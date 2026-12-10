"""FastAPI HTTP frontend pushing firmware jobs to RabbitMQ."""

import json
import logging
import re
import secrets
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, Any, cast

from fastapi import (
    Depends,
    FastAPI,
    File,
    Form,
    Header,
    HTTPException,
    Query,
    Request,
    Response,
    UploadFile,
    status,
)
from fastapi.responses import PlainTextResponse, StreamingResponse

from ents_testbed import __version__
from ents_testbed.broker import SubscriptionHandle, TestbedBroker
from ents_testbed.models import (
    ClientInfo,
    ClientListResponse,
    FirmwareType,
    HealthResponse,
    JobListResponse,
    JobResponse,
    JobStatus,
    ServerInfoResponse,
    StreamFormat,
)
from ents_testbed.server.config import ServerSettings
from ents_testbed.server.service import (
    JobConflictError,
    JobNotFoundError,
    TestbedService,
)

logger = logging.getLogger(__name__)

_HEX_OFFSET_RE = re.compile(r"^0x[0-9a-fA-F]+$")

_TAGS_METADATA = [
    {
        "name": "System",
        "description": "RabbitMQ health status and connected board versions.",
    },
    {
        "name": "Jobs",
        "description": (
            "Push firmware binaries into RabbitMQ, stream live serial logs, "
            "and inspect execution results."
        ),
    },
    {
        "name": "Clients",
        "description": "Inspect hardware runners reporting via RabbitMQ.",
    },
]

_STATUS_413 = getattr(status, "HTTP_413_CONTENT_TOO_LARGE", 413)
_STATUS_422 = getattr(status, "HTTP_422_UNPROCESSABLE_CONTENT", 422)


class UploadTooLargeError(ValueError):
    """Raised when an uploaded binary exceeds the configured limit."""


def _verify_bearer_token(
    expected: str | None,
    authorization: str | None,
) -> None:
    if expected is None:
        return
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing Bearer authentication token.",
        )
    token = authorization.removeprefix("Bearer ").strip()
    if not secrets.compare_digest(token, expected):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Invalid authentication token.",
        )


async def _read_upload_limited(upload: UploadFile, max_bytes: int) -> bytes:
    chunks: list[bytes] = []
    total = 0
    while True:
        chunk = await upload.read(65536)
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            raise UploadTooLargeError(
                f"Uploaded file exceeds maximum allowed {max_bytes} bytes."
            )
        chunks.append(chunk)
    return b"".join(chunks)


def _resolve_stream_format(
    explicit: StreamFormat | None,
    accept_header: str | None,
) -> StreamFormat:
    if explicit is not None:
        return explicit
    if accept_header and "text/plain" in accept_header.lower():
        return StreamFormat.TEXT
    return StreamFormat.SSE


def _format_text_event(item: dict[str, Any]) -> str:
    ev = item.get("event")
    if ev == "output":
        return str(item.get("chunk", ""))
    if ev == "status":
        cid = item.get("client_id")
        suffix = f" client={cid}" if cid else ""
        return (
            f"[testbed] job={item['job_id']} status={item['status']}{suffix}\n"
        )
    if ev == "done":
        job = item.get("job", {})
        reason = job.get("completion_reason")
        err = job.get("error")
        parts = [f"[testbed] status={job.get('status')}"]
        if reason:
            parts.append(f"reason={reason}")
        if err:
            parts.append(f"error={err}")
        line = " ".join(parts) + "\n"
        flash_out = job.get("flash_output", "")
        if job.get("status") == JobStatus.FAILED.value and flash_out:
            return f"{flash_out}\n{line}"
        return line
    return ""


def _build_stream_response(
    svc: TestbedService,
    job_id: str,
    fmt: StreamFormat,
    subscription: SubscriptionHandle | None = None,
) -> StreamingResponse:
    async def event_generator() -> AsyncIterator[str]:
        async for item in svc.stream_job_events(
            job_id,
            subscription=subscription,
        ):
            if fmt == StreamFormat.TEXT:
                rendered = _format_text_event(item)
                if rendered:
                    yield rendered
            else:
                ev_name = item["event"]
                data_json = json.dumps(item)
                yield f"event: {ev_name}\ndata: {data_json}\n\n"

    media = (
        "text/plain; charset=utf-8"
        if fmt == StreamFormat.TEXT
        else "text/event-stream"
    )
    return StreamingResponse(
        event_generator(),
        media_type=media,
        headers={"X-Job-Id": job_id},
    )


def get_service(request: Request) -> TestbedService:
    """Resolve the active :class:`TestbedService` from FastAPI app state."""
    return cast(TestbedService, request.app.state.service)


def create_app(
    settings: ServerSettings | None = None,
    broker: TestbedBroker | None = None,
) -> FastAPI:
    """Construct and configure the FastAPI HTTP frontend application.

    Args:
        settings: Optional server configuration settings.
        broker: Optional custom broker (defaults to RabbitMQ AMQP broker).

    Returns:
        Configured :class:`fastapi.FastAPI` instance with Swagger/ReDoc UI.
    """
    resolved_settings = settings or ServerSettings()
    service = TestbedService(resolved_settings, broker=broker)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncGenerator[None, None]:
        await service.startup()
        try:
            yield
        finally:
            await service.shutdown()

    app = FastAPI(
        title="ENTS Testbed Server API",
        version=__version__,
        description=(
            "HTTP frontend pushing ENTS firmware jobs into RabbitMQ and "
            "streaming serial output back from hardware testbed runners."
        ),
        openapi_tags=_TAGS_METADATA,
        lifespan=lifespan,
    )
    app.state.settings = resolved_settings
    app.state.service = service

    def require_api_auth(
        authorization: Annotated[str | None, Header()] = None,
    ) -> None:
        _verify_bearer_token(resolved_settings.api_token, authorization)

    @app.get(
        "/health",
        response_model=HealthResponse,
        tags=["System"],
        summary="RabbitMQ connectivity, client counts, and queue summary",
    )
    async def health(
        svc: Annotated[TestbedService, Depends(get_service)],
    ) -> HealthResponse:
        """Return server liveness, RabbitMQ connection, and client counts."""
        return await svc.get_health()

    @app.get(
        "/api/v1/info",
        response_model=ServerInfoResponse,
        tags=["System"],
        summary="Server capabilities and connected hardware versions",
    )
    async def server_info(
        svc: Annotated[TestbedService, Depends(get_service)],
    ) -> ServerInfoResponse:
        """Return supported firmware targets and online hardware versions."""
        clients = await svc.list_clients(include_offline=False)
        versions = sorted({c.hardware_version for c in clients})
        return ServerInfoResponse(
            name="ENTS Testbed Server",
            version=__version__,
            firmware_types=[fw.value for fw in FirmwareType],
            connected_hardware_versions=versions,
        )

    @app.post(
        "/api/v1/jobs",
        response_model=JobResponse,
        status_code=status.HTTP_202_ACCEPTED,
        tags=["Jobs"],
        summary="Push firmware to RabbitMQ and optionally stream output",
        dependencies=[Depends(require_api_auth)],
        responses={
            200: {
                "content": {
                    "text/event-stream": {},
                    "text/plain": {},
                },
                "description": (
                    "Live stream of status and serial output (`stream=true`)."
                ),
            },
            202: {
                "description": (
                    "Task stored in RabbitMQ and returned when `stream=false`."
                ),
            },
            413: {"description": "Uploaded binary exceeds size limit."},
            422: {"description": "Invalid parameters or empty payload."},
        },
    )
    async def submit_job(
        svc: Annotated[TestbedService, Depends(get_service)],
        file: Annotated[
            UploadFile,
            File(description="Compiled firmware binary (.bin/.elf/.tab)."),
        ],
        firmware_type: Annotated[
            FirmwareType,
            Form(description="Target firmware binary type."),
        ],
        hardware_version: Annotated[
            str | None,
            Form(description="Optional target hardware version filter."),
        ] = None,
        client_id: Annotated[
            str | None,
            Form(description="Optional target runner identifier."),
        ] = None,
        timeout_seconds: Annotated[
            float | None,
            Form(
                gt=0.0,
                description="Idle timeout (s) when no serial data arrives.",
            ),
        ] = None,
        runtime_seconds: Annotated[
            float | None,
            Form(
                gt=0.0,
                description="Total capture runtime duration in seconds.",
            ),
        ] = None,
        flash_offset: Annotated[
            str | None,
            Form(description="Optional hex flash address override."),
        ] = None,
        extra_file: Annotated[
            UploadFile | None,
            File(
                description="Optional secondary image (e.g. LittleFS binary)."
            ),
        ] = None,
        stream: Annotated[
            bool,
            Form(
                description=(
                    "Stream live serial output back in this HTTP response."
                )
            ),
        ] = True,
        stream_format: Annotated[
            StreamFormat | None,
            Form(description="Output stream format: `sse` or `text`."),
        ] = None,
        accept: Annotated[str | None, Header()] = None,
    ) -> Response:
        """Push firmware and execution settings into RabbitMQ.

        When ``stream=true`` (default), streams flashing status transitions and
        serial output directly back in the HTTP response body as SSE or plain
        text. When ``stream=false``, returns ``202 Accepted`` immediately with
        the queued job metadata.
        """
        if flash_offset is not None and not _HEX_OFFSET_RE.match(flash_offset):
            raise HTTPException(
                status_code=_STATUS_422,
                detail="`flash_offset` must be hex such as `0x10000`.",
            )

        try:
            primary_bytes = await _read_upload_limited(
                file,
                resolved_settings.max_upload_bytes,
            )
            extra_bytes = (
                await _read_upload_limited(
                    extra_file,
                    resolved_settings.max_upload_bytes,
                )
                if extra_file is not None
                else None
            )
        except UploadTooLargeError as exc:
            raise HTTPException(
                status_code=_STATUS_413,
                detail=str(exc),
            ) from exc

        if not primary_bytes:
            raise HTTPException(
                status_code=_STATUS_422,
                detail="Uploaded firmware file cannot be empty.",
            )
        if extra_file is not None and extra_bytes == b"":
            raise HTTPException(
                status_code=_STATUS_422,
                detail="Uploaded extra_file cannot be empty when provided.",
            )

        job, subscription = await svc.submit_job(
            firmware_type=firmware_type,
            filename=file.filename,
            binary_data=primary_bytes,
            extra_filename=(
                extra_file.filename if extra_file is not None else None
            ),
            extra_binary_data=extra_bytes,
            hardware_version=hardware_version,
            client_id=client_id,
            timeout_seconds=timeout_seconds,
            runtime_seconds=runtime_seconds,
            flash_offset=flash_offset,
            subscribe=stream,
        )

        if not stream:
            return Response(
                content=job.model_dump_json(),
                media_type="application/json",
                status_code=status.HTTP_202_ACCEPTED,
                headers={"X-Job-Id": job.job_id},
            )

        resolved_fmt = _resolve_stream_format(stream_format, accept)
        return _build_stream_response(
            svc,
            job.job_id,
            resolved_fmt,
            subscription=subscription,
        )

    @app.get(
        "/api/v1/jobs",
        response_model=JobListResponse,
        tags=["Jobs"],
        summary="List testbed jobs stored in RabbitMQ",
        dependencies=[Depends(require_api_auth)],
    )
    async def list_jobs(
        svc: Annotated[TestbedService, Depends(get_service)],
        job_status: Annotated[JobStatus | None, Query(alias="status")] = None,
        firmware_type: Annotated[FirmwareType | None, Query()] = None,
        hardware_version: Annotated[str | None, Query()] = None,
        limit: Annotated[int, Query(ge=1, le=200)] = 50,
        offset: Annotated[int, Query(ge=0)] = 0,
    ) -> JobListResponse:
        """List submitted jobs ordered from newest to oldest."""
        jobs, total = await svc.list_jobs(
            status=job_status,
            firmware_type=firmware_type,
            hardware_version=hardware_version,
            limit=limit,
            offset=offset,
        )
        return JobListResponse(jobs=jobs, total=total)

    @app.get(
        "/api/v1/jobs/{job_id}",
        response_model=JobResponse,
        tags=["Jobs"],
        summary="Get status and serial output for a job",
        dependencies=[Depends(require_api_auth)],
        responses={
            404: {"description": "Job not found."},
            408: {"description": "Wait timeout elapsed before completion."},
        },
    )
    async def get_job(
        job_id: str,
        svc: Annotated[TestbedService, Depends(get_service)],
        wait: Annotated[
            bool,
            Query(
                description="Block until the job finishes before returning."
            ),
        ] = False,
        wait_timeout_seconds: Annotated[
            float | None,
            Query(gt=0.0, description="Max seconds to wait when `wait=true`."),
        ] = None,
    ) -> JobResponse:
        """Fetch metadata and captured serial output for ``job_id``."""
        try:
            if wait:
                return await svc.wait_for_job(
                    job_id,
                    timeout=wait_timeout_seconds,
                )
            return await svc.get_job(job_id)
        except JobNotFoundError as exc:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=str(exc),
            ) from exc
        except TimeoutError as exc:
            raise HTTPException(
                status_code=status.HTTP_408_REQUEST_TIMEOUT,
                detail=f"Timed out waiting for job '{job_id}'.",
            ) from exc

    @app.get(
        "/api/v1/jobs/{job_id}/output",
        response_class=PlainTextResponse,
        tags=["Jobs"],
        summary="Get captured serial output as plain text",
        dependencies=[Depends(require_api_auth)],
        responses={404: {"description": "Job not found."}},
    )
    async def get_job_output(
        job_id: str,
        svc: Annotated[TestbedService, Depends(get_service)],
    ) -> PlainTextResponse:
        """Return captured serial output for ``job_id``."""
        try:
            job = await svc.get_job(job_id)
        except JobNotFoundError as exc:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=str(exc),
            ) from exc
        return PlainTextResponse(content=job.serial_output)

    @app.get(
        "/api/v1/jobs/{job_id}/stream",
        tags=["Jobs"],
        summary="Stream live job status and serial output from RabbitMQ",
        dependencies=[Depends(require_api_auth)],
        responses={
            200: {
                "content": {
                    "text/event-stream": {},
                    "text/plain": {},
                },
                "description": "Live stream of status and serial chunks.",
            },
            404: {"description": "Job not found."},
        },
    )
    async def stream_job(
        job_id: str,
        svc: Annotated[TestbedService, Depends(get_service)],
        stream_format: Annotated[
            StreamFormat | None,
            Query(
                alias="format", description="Output format: `sse` or `text`."
            ),
        ] = None,
        accept: Annotated[str | None, Header()] = None,
    ) -> StreamingResponse:
        """Stream status transitions and serial output for ``job_id``."""
        try:
            await svc.get_job(job_id)
        except JobNotFoundError as exc:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=str(exc),
            ) from exc
        resolved_fmt = _resolve_stream_format(stream_format, accept)
        return _build_stream_response(svc, job_id, resolved_fmt)

    @app.post(
        "/api/v1/jobs/{job_id}/stop",
        response_model=JobResponse,
        tags=["Jobs"],
        summary="Cancel a queued job or stop an executing job",
        dependencies=[Depends(require_api_auth)],
        responses={404: {"description": "Job not found."}},
    )
    async def stop_job(
        job_id: str,
        svc: Annotated[TestbedService, Depends(get_service)],
    ) -> JobResponse:
        """Broadcast cancellation for a queued or active job."""
        try:
            return await svc.stop_job(job_id)
        except JobNotFoundError as exc:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=str(exc),
            ) from exc

    @app.delete(
        "/api/v1/jobs/{job_id}",
        status_code=status.HTTP_204_NO_CONTENT,
        tags=["Jobs"],
        summary="Delete a completed or queued job",
        dependencies=[Depends(require_api_auth)],
        responses={
            404: {"description": "Job not found."},
            409: {"description": "Job is active and must be stopped first."},
        },
    )
    async def delete_job(
        job_id: str,
        svc: Annotated[TestbedService, Depends(get_service)],
    ) -> Response:
        """Delete job metadata from the RabbitMQ state stream."""
        try:
            await svc.delete_job(job_id)
        except JobNotFoundError as exc:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=str(exc),
            ) from exc
        except JobConflictError as exc:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=str(exc),
            ) from exc
        return Response(status_code=status.HTTP_204_NO_CONTENT)

    @app.get(
        "/api/v1/clients",
        response_model=ClientListResponse,
        tags=["Clients"],
        summary="List hardware testbed clients",
        dependencies=[Depends(require_api_auth)],
    )
    async def list_clients(
        svc: Annotated[TestbedService, Depends(get_service)],
        include_offline: Annotated[
            bool,
            Query(description="Include clients no longer heartbeating."),
        ] = True,
    ) -> ClientListResponse:
        """Return hardware clients reporting via RabbitMQ."""
        clients = await svc.list_clients(include_offline=include_offline)
        return ClientListResponse(clients=clients, total=len(clients))

    @app.get(
        "/api/v1/clients/{client_id}",
        response_model=ClientInfo,
        tags=["Clients"],
        summary="Inspect a single hardware testbed client",
        dependencies=[Depends(require_api_auth)],
        responses={404: {"description": "Client not found."}},
    )
    async def get_client(
        client_id: str,
        svc: Annotated[TestbedService, Depends(get_service)],
    ) -> ClientInfo:
        """Return hardware metadata and status for ``client_id``."""
        client = await svc.get_client(client_id)
        if client is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"Client '{client_id}' not found.",
            )
        return client

    return app
