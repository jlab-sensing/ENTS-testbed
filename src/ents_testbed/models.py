"""Shared schemas, enums, and RabbitMQ payload models for ENTS Testbed."""

from __future__ import annotations

import re
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Annotated, Any, Literal

from pydantic import BaseModel, Field, TypeAdapter

_SAFE_FILENAME_RE = re.compile(r"[^A-Za-z0-9._-]+")


def utc_now() -> datetime:
    """Return the current timezone-aware UTC timestamp.

    Returns:
        Current UTC ``datetime``.
    """
    return datetime.now(UTC)


def sanitize_filename(
    filename: str | None,
    fallback: str = "firmware.bin",
) -> str:
    """Sanitize an uploaded filename to a safe single-segment basename.

    Args:
        filename: Original caller-supplied filename.
        fallback: Fallback name when ``filename`` is empty or unsafe.

    Returns:
        Sanitized filename containing safe ASCII basename characters.
    """
    if not filename:
        return fallback
    basename = Path(filename).name.strip()
    cleaned = _SAFE_FILENAME_RE.sub("_", basename).strip(".")
    if not cleaned or cleaned in {".", ".."}:
        return fallback
    return cleaned[:128]


class FirmwareType(StrEnum):
    """Supported ENTS firmware binary targets."""

    PIO_STM32 = "pio-stm32"
    PIO_ESP32 = "pio-esp32"
    TOCK_KERNEL = "tock-kernel"
    TOCK_APP = "tock-app"
    TOCK_ESP32 = "tock-esp32"


class StreamFormat(StrEnum):
    """Supported HTTP streaming output encodings."""

    SSE = "sse"
    TEXT = "text"


class JobStatus(StrEnum):
    """Lifecycle states of a testbed flashing job."""

    QUEUED = "queued"
    FLASHING = "flashing"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"

    def is_terminal(self) -> bool:
        """Return whether the job has reached a terminal state.

        Returns:
            ``True`` when no further state transitions can occur.
        """
        return self in {
            JobStatus.COMPLETED,
            JobStatus.FAILED,
            JobStatus.CANCELLED,
        }


class CompletionReason(StrEnum):
    """Reason why firmware serial monitoring finished."""

    TIMEOUT = "timeout"
    RUNTIME = "runtime"
    EOF = "eof"
    CANCELLED = "cancelled"
    FLASH_ERROR = "flash_error"
    CLIENT_ERROR = "client_error"


class ClientStatus(StrEnum):
    """Availability states advertised by a hardware runner client."""

    IDLE = "idle"
    BUSY = "busy"
    OFFLINE = "offline"


class JobTaskPayload(BaseModel):
    """Task message stored in RabbitMQ with firmware and run parameters."""

    job_id: str
    firmware_type: FirmwareType
    filename: str
    binary_b64: str
    extra_filename: str | None = None
    extra_binary_b64: str | None = None
    hardware_version: str | None = None
    client_id: str | None = None
    timeout_seconds: float | None = Field(default=None, gt=0.0)
    runtime_seconds: float | None = Field(default=None, gt=0.0)
    flash_offset: str | None = None
    created_at: datetime


class JobQueuedEvent(BaseModel):
    """Initial event emitted when a job is published to RabbitMQ."""

    event: Literal["queued"] = "queued"
    job_id: str
    firmware_type: FirmwareType
    filename: str
    extra_filename: str | None = None
    hardware_version: str | None = None
    client_id: str | None = None
    timeout_seconds: float | None = None
    runtime_seconds: float | None = None
    flash_offset: str | None = None
    timestamp: datetime


class JobStatusEvent(BaseModel):
    """Progress transition emitted by a client while handling a job."""

    event: Literal["status"] = "status"
    job_id: str
    status: Literal[JobStatus.FLASHING, JobStatus.RUNNING]
    client_id: str
    flash_output: str = ""
    timestamp: datetime


class JobChunkEvent(BaseModel):
    """Live serial output chunk emitted while firmware executes."""

    event: Literal["output"] = "output"
    job_id: str
    client_id: str
    chunk: str
    timestamp: datetime


class JobDoneEvent(BaseModel):
    """Terminal job outcome persisted in RabbitMQ."""

    event: Literal["done"] = "done"
    job_id: str
    status: Literal[
        JobStatus.COMPLETED,
        JobStatus.FAILED,
        JobStatus.CANCELLED,
    ]
    client_id: str | None = None
    completion_reason: CompletionReason | None = None
    serial_output: str = ""
    flash_output: str = ""
    error: str | None = None
    timestamp: datetime


class JobDeletedEvent(BaseModel):
    """Tombstone emitted when a job record is removed."""

    event: Literal["deleted"] = "deleted"
    job_id: str
    timestamp: datetime


JobEvent = Annotated[
    JobQueuedEvent
    | JobStatusEvent
    | JobChunkEvent
    | JobDoneEvent
    | JobDeletedEvent,
    Field(discriminator="event"),
]

_JOB_EVENT_ADAPTER: TypeAdapter[JobEvent] = TypeAdapter(JobEvent)


def parse_job_event(payload: dict[str, Any] | bytes | str) -> JobEvent:
    """Validate and decode a serialized :data:`JobEvent` payload.

    Args:
        payload: Parsed dictionary or JSON bytes/string.

    Returns:
        Typed :data:`JobEvent` model instance.
    """
    if isinstance(payload, (bytes, str)):
        return _JOB_EVENT_ADAPTER.validate_json(payload)
    return _JOB_EVENT_ADAPTER.validate_python(payload)


class ClientPresenceEvent(BaseModel):
    """Heartbeat and capability advertisement from a hardware client."""

    client_id: str
    hardware_version: str
    status: ClientStatus
    supported_firmware_types: list[str] = Field(default_factory=list)
    current_job_id: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)
    timestamp: datetime


class StopJobCommand(BaseModel):
    """Cancellation command broadcast over RabbitMQ control exchange."""

    job_id: str
    reason: str = "cancelled"
    timestamp: datetime


class JobResponse(BaseModel):
    """HTTP API representation of a submitted firmware job and its results."""

    job_id: str = Field(description="Unique identifier for the job.")
    firmware_type: FirmwareType = Field(
        description="Target firmware binary type."
    )
    status: JobStatus = Field(
        description="Current lifecycle status of the job."
    )
    filename: str = Field(description="Sanitized binary filename.")
    extra_filename: str | None = Field(
        default=None,
        description="Optional secondary binary filename.",
    )
    hardware_version: str | None = Field(
        default=None,
        description="Requested ENTS hardware version filter.",
    )
    client_id: str | None = Field(
        default=None,
        description="Requested specific testbed client identifier.",
    )
    assigned_client_id: str | None = Field(
        default=None,
        description="Client identifier executing or having executed the job.",
    )
    timeout_seconds: float | None = Field(
        default=None,
        gt=0.0,
        description="Idle timeout in seconds after serial silence.",
    )
    runtime_seconds: float | None = Field(
        default=None,
        gt=0.0,
        description="Total serial capture runtime duration in seconds.",
    )
    flash_offset: str | None = Field(
        default=None,
        description="Optional hex flash address override.",
    )
    completion_reason: CompletionReason | None = Field(
        default=None,
        description="Reason serial capture or job execution ended.",
    )
    created_at: datetime = Field(
        description="UTC timestamp when the job was submitted."
    )
    started_at: datetime | None = Field(
        default=None,
        description="UTC timestamp when flashing or execution began.",
    )
    completed_at: datetime | None = Field(
        default=None,
        description="UTC timestamp when the job reached a terminal state.",
    )
    serial_output: str = Field(
        default="",
        description="Captured serial output from flashed firmware.",
    )
    flash_output: str = Field(
        default="",
        description="Diagnostic stdout/stderr from flashing commands.",
    )
    error: str | None = Field(
        default=None,
        description="Failure reason if the job failed.",
    )


class JobListResponse(BaseModel):
    """Paginated list of testbed jobs."""

    jobs: list[JobResponse] = Field(description="Matching job records.")
    total: int = Field(ge=0, description="Total number of matching jobs.")


class ClientInfo(BaseModel):
    """Information about a hardware testbed client reported via RabbitMQ."""

    client_id: str = Field(description="Unique client identifier.")
    hardware_version: str = Field(
        description="Hardware version advertised by the client."
    )
    status: ClientStatus = Field(description="Current availability state.")
    supported_firmware_types: list[str] = Field(
        default_factory=list,
        description="Firmware targets this client can flash.",
    )
    current_job_id: str | None = Field(
        default=None,
        description="Currently executing job identifier, if busy.",
    )
    metadata: dict[str, Any] = Field(
        default_factory=dict,
        description="Reported metadata such as configured serial ports.",
    )
    first_seen_at: datetime = Field(
        description="UTC timestamp when client presence was first recorded."
    )
    last_seen_at: datetime = Field(
        description="UTC timestamp of most recent heartbeat."
    )


class ClientListResponse(BaseModel):
    """List of hardware testbed clients."""

    clients: list[ClientInfo] = Field(description="Known hardware clients.")
    total: int = Field(ge=0, description="Total number of clients returned.")


class HealthResponse(BaseModel):
    """Health check summary for the testbed server."""

    status: str = Field(
        description="Overall health indicator (`ok` / `error`)."
    )
    rabbitmq_connected: bool = Field(
        description="Whether the AMQP connection to RabbitMQ is open."
    )
    clients_online: int = Field(
        ge=0, description="Number of online hardware clients."
    )
    clients_idle: int = Field(
        ge=0, description="Number of idle online hardware clients."
    )
    queued_jobs: int = Field(
        ge=0, description="Number of jobs currently waiting in RabbitMQ."
    )
    active_jobs: int = Field(
        ge=0, description="Number of jobs currently executing."
    )


class ServerInfoResponse(BaseModel):
    """Server capabilities and connected hardware inventory."""

    name: str = Field(description="Service name.")
    version: str = Field(description="Service version.")
    firmware_types: list[str] = Field(
        description="Supported firmware binary types."
    )
    connected_hardware_versions: list[str] = Field(
        description="Hardware versions currently advertised online."
    )
