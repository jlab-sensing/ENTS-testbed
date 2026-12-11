"""RabbitMQ-backed testbed job orchestration and state projection."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import logging
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from ents_testbed.broker import (
    ConsumerHandle,
    RabbitMQBroker,
    SubscriptionHandle,
    TestbedBroker,
)
from ents_testbed.models import (
    ClientInfo,
    ClientPresenceEvent,
    ClientStatus,
    CompletionReason,
    FirmwareType,
    HealthResponse,
    JobChunkEvent,
    JobDeletedEvent,
    JobDoneEvent,
    JobEvent,
    JobQueuedEvent,
    JobResponse,
    JobStatus,
    JobStatusEvent,
    JobTaskPayload,
    StopJobCommand,
    sanitize_filename,
    utc_now,
)
from ents_testbed.server.config import ServerSettings

logger = logging.getLogger(__name__)


class JobNotFoundError(LookupError):
    """Raised when a requested job identifier does not exist."""


class JobConflictError(RuntimeError):
    """Raised when an operation conflicts with the job's current state."""


@dataclass
class _ProjectedJob:
    job_id: str
    firmware_type: FirmwareType
    status: JobStatus
    filename: str
    created_at: datetime
    extra_filename: str | None = None
    hardware_version: str | None = None
    client_id: str | None = None
    assigned_client_id: str | None = None
    timeout_seconds: float | None = None
    runtime_seconds: float | None = None
    flash_offset: str | None = None
    completion_reason: CompletionReason | None = None
    started_at: datetime | None = None
    completed_at: datetime | None = None
    serial_output: str = ""
    flash_output: str = ""
    error: str | None = None

    def to_response(self) -> JobResponse:
        return JobResponse(
            job_id=self.job_id,
            firmware_type=self.firmware_type,
            status=self.status,
            filename=self.filename,
            extra_filename=self.extra_filename,
            hardware_version=self.hardware_version,
            client_id=self.client_id,
            assigned_client_id=self.assigned_client_id,
            timeout_seconds=self.timeout_seconds,
            runtime_seconds=self.runtime_seconds,
            flash_offset=self.flash_offset,
            completion_reason=self.completion_reason,
            created_at=self.created_at,
            started_at=self.started_at,
            completed_at=self.completed_at,
            serial_output=self.serial_output,
            flash_output=self.flash_output,
            error=self.error,
        )


@dataclass
class _ProjectedClient:
    client_id: str
    hardware_version: str
    status: ClientStatus
    supported_firmware_types: list[str]
    current_job_id: str | None
    metadata: dict[str, Any]
    first_seen_at: datetime
    last_seen_at: datetime

    def to_info(self, offline_timeout_seconds: float) -> ClientInfo:
        status = self.status
        elapsed = (utc_now() - self.last_seen_at).total_seconds()
        if (
            status != ClientStatus.OFFLINE
            and elapsed > offline_timeout_seconds
        ):
            status = ClientStatus.OFFLINE
        return ClientInfo(
            client_id=self.client_id,
            hardware_version=self.hardware_version,
            status=status,
            supported_firmware_types=list(self.supported_firmware_types),
            current_job_id=(
                None if status == ClientStatus.OFFLINE else self.current_job_id
            ),
            metadata=dict(self.metadata),
            first_seen_at=self.first_seen_at,
            last_seen_at=self.last_seen_at,
        )


class TestbedService:
    """Publishes tasks to RabbitMQ and mirrors state from RabbitMQ streams."""

    __test__ = False

    def __init__(
        self,
        settings: ServerSettings,
        broker: TestbedBroker | None = None,
    ) -> None:
        """Initialize the service with settings and a RabbitMQ broker.

        Args:
            settings: Server runtime configuration.
            broker: Optional custom broker (:class:`RabbitMQBroker` default).
        """
        self.settings = settings
        self.broker: TestbedBroker = broker or RabbitMQBroker(
            settings.rabbitmq_url,
            job_stream_max_age=settings.job_stream_max_age,
            job_stream_max_bytes=settings.job_stream_max_bytes,
        )
        self._lock = asyncio.Lock()
        self._jobs: dict[str, _ProjectedJob] = {}
        self._clients: dict[str, _ProjectedClient] = {}
        self._completion_events: dict[str, asyncio.Event] = {}
        self._handles: list[ConsumerHandle] = []

    async def startup(self) -> None:
        """Connect to RabbitMQ and hydrate state from RabbitMQ streams."""
        await self.broker.connect()
        self._handles.append(
            await self.broker.consume_job_state_stream(self._on_job_event)
        )
        self._handles.append(
            await self.broker.consume_live_chunks(self._on_live_chunk)
        )
        self._handles.append(
            await self.broker.consume_client_presence_stream(
                self._on_client_presence
            )
        )

    async def shutdown(self) -> None:
        """Close RabbitMQ consumers and the broker connection."""
        for handle in self._handles:
            await handle.close()
        self._handles.clear()
        await self.broker.close()

    async def submit_job(
        self,
        *,
        firmware_type: FirmwareType,
        filename: str | None,
        binary_data: bytes,
        extra_filename: str | None = None,
        extra_binary_data: bytes | None = None,
        hardware_version: str | None = None,
        client_id: str | None = None,
        timeout_seconds: float | None = None,
        runtime_seconds: float | None = None,
        flash_offset: str | None = None,
        subscribe: bool = False,
    ) -> tuple[JobResponse, SubscriptionHandle | None]:
        """Encode firmware payload and publish task + metadata to RabbitMQ.

        Args:
            firmware_type: Target firmware binary type.
            filename: Uploaded primary firmware filename.
            binary_data: Raw bytes of the primary firmware artifact.
            extra_filename: Optional secondary image filename.
            extra_binary_data: Optional bytes of the secondary artifact.
            hardware_version: Optional target ENTS hardware version.
            client_id: Optional specific runner identifier.
            timeout_seconds: Idle timeout when no serial data arrives.
            runtime_seconds: Total capture runtime duration in seconds.
            flash_offset: Optional hex flash address override.
            subscribe: Attach a live RabbitMQ subscription before publishing.

        Returns:
            Tuple of ``(initial_job_response, optional_live_subscription)``.
        """
        job_id = uuid.uuid4().hex
        now = utc_now()
        safe_name = sanitize_filename(filename, fallback="firmware.bin")
        safe_extra = (
            sanitize_filename(extra_filename, fallback="extra.bin")
            if extra_binary_data is not None
            else None
        )

        eff_timeout = timeout_seconds
        eff_runtime = runtime_seconds
        if eff_timeout is None and eff_runtime is None:
            eff_timeout = self.settings.default_timeout_seconds
            eff_runtime = self.settings.default_runtime_seconds

        subscription: SubscriptionHandle | None = None
        if subscribe:
            subscription = await self.broker.subscribe_job(job_id)

        try:
            queued_event = JobQueuedEvent(
                job_id=job_id,
                firmware_type=firmware_type,
                filename=safe_name,
                extra_filename=safe_extra,
                hardware_version=hardware_version,
                client_id=client_id,
                timeout_seconds=eff_timeout,
                runtime_seconds=eff_runtime,
                flash_offset=flash_offset,
                timestamp=now,
            )
            task = JobTaskPayload(
                job_id=job_id,
                firmware_type=firmware_type,
                filename=safe_name,
                binary_b64=base64.b64encode(binary_data).decode("ascii"),
                extra_filename=safe_extra,
                extra_binary_b64=(
                    base64.b64encode(extra_binary_data).decode("ascii")
                    if extra_binary_data is not None
                    else None
                ),
                hardware_version=hardware_version,
                client_id=client_id,
                timeout_seconds=eff_timeout,
                runtime_seconds=eff_runtime,
                flash_offset=flash_offset,
                created_at=now,
            )

            await self._on_job_event(queued_event)
            await self.broker.publish_job_state(queued_event)
            await self.broker.publish_task(task)
        except Exception:
            if subscription is not None:
                await subscription.close()
            raise

        job = await self.get_job(job_id)
        return job, subscription

    async def get_job(self, job_id: str) -> JobResponse:
        """Retrieve a job record projected from RabbitMQ.

        Args:
            job_id: Job identifier.

        Returns:
            Current :class:`~ents_testbed.models.JobResponse`.

        Raises:
            JobNotFoundError: If ``job_id`` is unknown.
        """
        async with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise JobNotFoundError(f"Job '{job_id}' not found.")
            return job.to_response()

    async def list_jobs(
        self,
        *,
        status: JobStatus | None = None,
        firmware_type: FirmwareType | None = None,
        hardware_version: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> tuple[list[JobResponse], int]:
        """List jobs stored in RabbitMQ sorted newest first.

        Args:
            status: Optional status filter.
            firmware_type: Optional firmware type filter.
            hardware_version: Optional hardware version filter.
            limit: Maximum number of records returned.
            offset: Pagination offset.

        Returns:
            Tuple of ``(matching_jobs, total_count)``.
        """
        async with self._lock:
            items = list(self._jobs.values())
            if status is not None:
                items = [j for j in items if j.status == status]
            if firmware_type is not None:
                items = [j for j in items if j.firmware_type == firmware_type]
            if hardware_version is not None:
                items = [
                    j for j in items if j.hardware_version == hardware_version
                ]
            items.sort(key=lambda j: j.created_at, reverse=True)
            total = len(items)
            page = items[offset : offset + limit]
            return [j.to_response() for j in page], total

    async def wait_for_job(
        self,
        job_id: str,
        timeout: float | None = None,
    ) -> JobResponse:
        """Wait until ``job_id`` reaches a terminal status.

        Args:
            job_id: Job identifier.
            timeout: Optional maximum wait time in seconds.

        Returns:
            Terminal :class:`~ents_testbed.models.JobResponse`.

        Raises:
            JobNotFoundError: If ``job_id`` does not exist.
            TimeoutError: If ``timeout`` elapses before completion.
        """
        async with self._lock:
            if job_id not in self._jobs:
                raise JobNotFoundError(f"Job '{job_id}' not found.")
            event = self._completion_events[job_id]

        if not event.is_set():
            await asyncio.wait_for(event.wait(), timeout=timeout)
        return await self.get_job(job_id)

    async def stop_job(self, job_id: str) -> JobResponse:
        """Broadcast cancellation for a queued or running job.

        Args:
            job_id: Job identifier.

        Returns:
            Updated :class:`~ents_testbed.models.JobResponse`.

        Raises:
            JobNotFoundError: If ``job_id`` does not exist.
        """
        async with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise JobNotFoundError(f"Job '{job_id}' not found.")
            is_terminal = job.status.is_terminal()
            is_queued = job.status == JobStatus.QUEUED
            current_serial = job.serial_output
            current_flash = job.flash_output

        if is_terminal:
            return await self.get_job(job_id)

        now = utc_now()
        cmd = StopJobCommand(job_id=job_id, reason="cancelled", timestamp=now)
        await self.broker.publish_stop_command(cmd)

        if is_queued:
            done_evt = JobDoneEvent(
                job_id=job_id,
                status=JobStatus.CANCELLED,
                completion_reason=CompletionReason.CANCELLED,
                serial_output=current_serial,
                flash_output=current_flash,
                timestamp=now,
            )
            await self._on_job_event(done_evt)
            await self.broker.publish_job_state(done_evt)

        return await self.get_job(job_id)

    async def delete_job(self, job_id: str) -> None:
        """Delete a non-executing job record from the RabbitMQ state stream.

        Args:
            job_id: Job identifier to remove.

        Raises:
            JobNotFoundError: If ``job_id`` does not exist.
            JobConflictError: If ``job_id`` is currently running on hardware.
        """
        async with self._lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise JobNotFoundError(f"Job '{job_id}' not found.")
            if not job.status.is_terminal() and job.status != JobStatus.QUEUED:
                raise JobConflictError(
                    f"Cannot delete active job '{job_id}' in status "
                    f"'{job.status.value}'."
                )

        deleted = JobDeletedEvent(job_id=job_id, timestamp=utc_now())
        await self._on_job_event(deleted)
        await self.broker.publish_job_state(deleted)

    async def stream_job_events(
        self,
        job_id: str,
        subscription: SubscriptionHandle | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        """Yield structured events for ``job_id`` from RabbitMQ until done.

        Args:
            job_id: Target job identifier.
            subscription: Optional pre-opened subscription from
                :meth:`submit_job`.

        Yields:
            Event dictionaries formatted for SSE or text streaming.

        Raises:
            JobNotFoundError: If ``job_id`` is unknown.
        """
        pre_bound = subscription is not None
        sub = subscription or await self.broker.subscribe_job(job_id)
        try:
            async with self._lock:
                job = self._jobs.get(job_id)
                if job is None:
                    raise JobNotFoundError(f"Job '{job_id}' not found.")
                snapshot = job.to_response()

            yield {
                "event": "status",
                "job_id": job_id,
                "status": snapshot.status.value,
                "client_id": snapshot.assigned_client_id,
            }
            if not pre_bound and snapshot.serial_output:
                yield {
                    "event": "output",
                    "job_id": job_id,
                    "chunk": snapshot.serial_output,
                }
            if snapshot.status.is_terminal():
                yield {
                    "event": "done",
                    "job": snapshot.model_dump(mode="json"),
                }
                return

            last_status = snapshot.status
            async for event in sub:
                await self._on_job_event(event)
                if isinstance(event, JobQueuedEvent):
                    continue
                if isinstance(event, JobStatusEvent):
                    if event.status != last_status:
                        last_status = event.status
                        yield {
                            "event": "status",
                            "job_id": job_id,
                            "status": event.status.value,
                            "client_id": event.client_id,
                        }
                elif isinstance(event, JobChunkEvent):
                    yield {
                        "event": "output",
                        "job_id": job_id,
                        "chunk": event.chunk,
                    }
                elif isinstance(event, JobDoneEvent):
                    final_job = await self.get_job(job_id)
                    yield {
                        "event": "done",
                        "job": final_job.model_dump(mode="json"),
                    }
                    return
                elif isinstance(event, JobDeletedEvent):
                    return
        finally:
            await sub.close()

    async def list_clients(
        self,
        *,
        include_offline: bool = True,
    ) -> list[ClientInfo]:
        """Return hardware clients observed via RabbitMQ presence events."""
        async with self._lock:
            timeout = self.settings.client_offline_timeout_seconds
            infos = [c.to_info(timeout) for c in self._clients.values()]
            if not include_offline:
                infos = [c for c in infos if c.status != ClientStatus.OFFLINE]
            return sorted(infos, key=lambda c: c.client_id)

    async def get_client(self, client_id: str) -> ClientInfo | None:
        """Return status and metadata for a single client identifier."""
        async with self._lock:
            client = self._clients.get(client_id)
            if client is None:
                return None
            return client.to_info(self.settings.client_offline_timeout_seconds)

    async def get_health(self) -> HealthResponse:
        """Summarize RabbitMQ state, online clients, and queue depths."""
        async with self._lock:
            timeout = self.settings.client_offline_timeout_seconds
            clients = [c.to_info(timeout) for c in self._clients.values()]
            online = [c for c in clients if c.status != ClientStatus.OFFLINE]
            idle = [c for c in online if c.status == ClientStatus.IDLE]
            queued = sum(
                1 for j in self._jobs.values() if j.status == JobStatus.QUEUED
            )
            active = sum(
                1
                for j in self._jobs.values()
                if j.status in {JobStatus.FLASHING, JobStatus.RUNNING}
            )
            connected = self.broker.is_connected()
            return HealthResponse(
                status="ok" if connected else "degraded",
                rabbitmq_connected=connected,
                clients_online=len(online),
                clients_idle=len(idle),
                queued_jobs=queued,
                active_jobs=active,
            )

    # ------------------------------------------------------------------
    # Idempotent RabbitMQ stream projections
    # ------------------------------------------------------------------

    async def _on_job_event(self, event: JobEvent) -> None:
        async with self._lock:
            if isinstance(event, JobQueuedEvent):
                if event.job_id in self._jobs:
                    return
                self._jobs[event.job_id] = _ProjectedJob(
                    job_id=event.job_id,
                    firmware_type=event.firmware_type,
                    status=JobStatus.QUEUED,
                    filename=event.filename,
                    extra_filename=event.extra_filename,
                    hardware_version=event.hardware_version,
                    client_id=event.client_id,
                    timeout_seconds=event.timeout_seconds,
                    runtime_seconds=event.runtime_seconds,
                    flash_offset=event.flash_offset,
                    created_at=event.timestamp,
                )
                self._completion_events.setdefault(
                    event.job_id,
                    asyncio.Event(),
                )
                return

            if isinstance(event, JobDeletedEvent):
                self._jobs.pop(event.job_id, None)
                ev = self._completion_events.pop(event.job_id, None)
                if ev is not None:
                    ev.set()
                return

            job = self._jobs.get(event.job_id)
            if job is None:
                return

            if isinstance(event, JobStatusEvent):
                if job.status.is_terminal():
                    return
                job.status = event.status
                job.assigned_client_id = event.client_id
                if job.started_at is None:
                    job.started_at = event.timestamp
                if event.flash_output:
                    job.flash_output = event.flash_output
                return

            if isinstance(event, JobDoneEvent):
                if job.status.is_terminal():
                    return
                job.status = event.status
                if event.client_id is not None:
                    job.assigned_client_id = event.client_id
                job.completion_reason = event.completion_reason
                if event.serial_output:
                    job.serial_output = event.serial_output
                if event.flash_output:
                    job.flash_output = event.flash_output
                job.error = event.error
                job.completed_at = event.timestamp
                ev = self._completion_events.get(event.job_id)
                if ev is not None:
                    ev.set()

    async def _on_live_chunk(self, event: JobChunkEvent) -> None:
        async with self._lock:
            job = self._jobs.get(event.job_id)
            if job is None or job.status.is_terminal():
                return
            if event.chunk:
                job.serial_output += event.chunk

    async def _on_client_presence(self, event: ClientPresenceEvent) -> None:
        async with self._lock:
            existing = self._clients.get(event.client_id)
            if existing is None:
                self._clients[event.client_id] = _ProjectedClient(
                    client_id=event.client_id,
                    hardware_version=event.hardware_version,
                    status=event.status,
                    supported_firmware_types=list(
                        event.supported_firmware_types
                    ),
                    current_job_id=event.current_job_id,
                    metadata=dict(event.metadata),
                    first_seen_at=event.timestamp,
                    last_seen_at=event.timestamp,
                )
                return
            if event.timestamp < existing.last_seen_at:
                return
            existing.hardware_version = event.hardware_version
            existing.status = event.status
            existing.supported_firmware_types = list(
                event.supported_firmware_types
            )
            existing.current_job_id = event.current_job_id
            existing.metadata = dict(event.metadata)
            existing.last_seen_at = event.timestamp


async def drain_iterator(iterator: AsyncIterator[Any]) -> None:
    """Safely close an async iterator if interrupted."""
    aclose = getattr(iterator, "aclose", None)
    if aclose is not None:
        with contextlib.suppress(Exception):
            await aclose()
