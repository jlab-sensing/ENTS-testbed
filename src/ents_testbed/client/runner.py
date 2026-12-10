"""RabbitMQ worker runner connecting local ENTS hardware to queues."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import logging
import shutil
from pathlib import Path
from typing import Any

from ents_testbed.broker import (
    ConsumerHandle,
    RabbitMQBroker,
    TaskDelivery,
    TestbedBroker,
)
from ents_testbed.client.config import ClientSettings, FlashCommandsConfig
from ents_testbed.client.flasher import (
    CommandRunner,
    FirmwareFlasher,
    FlashError,
    build_template_context,
    validate_artifact,
)
from ents_testbed.client.serial_monitor import (
    AsyncSerialReader,
    SerialFactory,
    capture_serial_output,
    default_serial_factory,
)
from ents_testbed.models import (
    ClientPresenceEvent,
    ClientStatus,
    CompletionReason,
    JobChunkEvent,
    JobDoneEvent,
    JobStatus,
    JobStatusEvent,
    JobTaskPayload,
    StopJobCommand,
    utc_now,
)

logger = logging.getLogger(__name__)


class TestbedClient:
    """Consumes firmware tasks from RabbitMQ and executes them on hardware."""

    __test__ = False

    def __init__(
        self,
        settings: ClientSettings,
        flash_config: FlashCommandsConfig,
        *,
        broker: TestbedBroker | None = None,
        command_runner: CommandRunner | None = None,
        serial_factory: SerialFactory | None = None,
    ) -> None:
        """Initialize the hardware runner client.

        Args:
            settings: User-configured settings including ``hardware_version``.
            flash_config: Declarative flashing commands configuration.
            broker: Optional custom broker (defaults to RabbitMQ AMQP broker).
            command_runner: Optional subprocess runner override for tests.
            serial_factory: Optional serial port factory override for tests.
        """
        self.settings = settings
        self.flash_config = flash_config
        self.broker: TestbedBroker = broker or RabbitMQBroker(
            settings.rabbitmq_url
        )
        self.flasher = FirmwareFlasher(runner=command_runner)
        self._serial_factory = serial_factory or default_serial_factory

        self._stop_runner = asyncio.Event()
        self._cancelled_jobs: set[str] = set()
        self._active_job_id: str | None = None
        self._active_job_stop: asyncio.Event | None = None
        self._status = ClientStatus.IDLE
        self._job_exec_lock = asyncio.Lock()

    def stop(self) -> None:
        """Request graceful shutdown of the client runner loop."""
        self._stop_runner.set()
        if self._active_job_stop is not None:
            self._active_job_stop.set()

    async def run_forever(self) -> None:
        """Maintain RabbitMQ connectivity with exponential-backoff retries."""
        delay = self.settings.reconnect_initial_delay_seconds
        while not self._stop_runner.is_set():
            try:
                logger.info(
                    "Connecting to RabbitMQ (client_id=%s, hw=%s)",
                    self.settings.client_id,
                    self.settings.hardware_version,
                )
                await self.broker.connect()
                delay = self.settings.reconnect_initial_delay_seconds
                await self._run_connected_session()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if self._stop_runner.is_set():
                    break
                logger.warning(
                    "RabbitMQ connection error (%s); retrying in %.1fs",
                    exc,
                    delay,
                )
                try:
                    await asyncio.wait_for(
                        self._stop_runner.wait(),
                        timeout=delay,
                    )
                except TimeoutError:
                    delay = min(
                        delay * 2.0,
                        self.settings.reconnect_max_delay_seconds,
                    )
            finally:
                with contextlib.suppress(Exception):
                    await self.broker.close()

    async def _run_connected_session(self) -> None:
        handles: list[ConsumerHandle] = []
        handles.append(
            await self.broker.consume_cancellations_stream(self._on_cancel)
        )
        handles.append(
            await self.broker.consume_control_commands(self._on_cancel)
        )
        await self._publish_presence(ClientStatus.IDLE, current_job_id=None)

        heartbeat_task = asyncio.create_task(self._heartbeat_loop())
        try:
            handles.append(
                await self.broker.consume_tasks(
                    client_id=self.settings.client_id,
                    hardware_version=self.settings.hardware_version,
                    handler=self._handle_task_delivery,
                )
            )
            await self._stop_runner.wait()
        finally:
            heartbeat_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await heartbeat_task
            if self.broker.is_connected():
                with contextlib.suppress(Exception):
                    await self._publish_presence(
                        ClientStatus.OFFLINE,
                        current_job_id=None,
                    )
            for handle in handles:
                with contextlib.suppress(Exception):
                    await handle.close()

    async def _on_cancel(self, cmd: StopJobCommand) -> None:
        self._cancelled_jobs.add(cmd.job_id)
        if self._active_job_id == cmd.job_id and self._active_job_stop:
            logger.info("Stopping active job %s (%s)", cmd.job_id, cmd.reason)
            self._active_job_stop.set()

    async def _heartbeat_loop(self) -> None:
        while not self._stop_runner.is_set():
            await asyncio.sleep(self.settings.heartbeat_interval_seconds)
            try:
                await self._publish_presence(
                    self._status,
                    current_job_id=self._active_job_id,
                )
            except Exception:
                return

    async def _publish_presence(
        self,
        status: ClientStatus,
        *,
        current_job_id: str | None,
    ) -> None:
        self._status = status
        metadata: dict[str, Any] = {
            "serial_ports": {
                k: v.port for k, v in self.settings.serial_ports.items()
            },
        }
        await self.broker.publish_client_presence(
            ClientPresenceEvent(
                client_id=self.settings.client_id,
                hardware_version=self.settings.hardware_version,
                status=status,
                supported_firmware_types=list(
                    self.flash_config.firmware_types.keys()
                ),
                current_job_id=current_job_id,
                metadata=metadata,
                timestamp=utc_now(),
            )
        )

    async def _handle_task_delivery(self, delivery: TaskDelivery) -> None:
        task = delivery.task
        async with self._job_exec_lock:
            if task.job_id in self._cancelled_jobs:
                logger.info("Skipping cancelled queued job %s", task.job_id)
                await delivery.ack()
                return

            self._active_job_id = task.job_id
            stop_event = asyncio.Event()
            self._active_job_stop = stop_event
            done_event = await self._execute_task(task, stop_event)

            # Release serial port and job state BEFORE acknowledging RabbitMQ
            # so no subsequent task is dispatched onto a busy serial device.
            self._active_job_id = None
            self._active_job_stop = None
            await self._publish_presence(
                ClientStatus.IDLE,
                current_job_id=None,
            )
            await self.broker.publish_job_state(done_event)
            await delivery.ack()

    async def _execute_task(
        self,
        task: JobTaskPayload,
        stop_event: asyncio.Event,
    ) -> JobDoneEvent:
        job_dir = self.settings.work_dir / task.job_id
        reader: AsyncSerialReader | None = None
        flash_parts: list[str] = []

        try:
            if (
                task.hardware_version is not None
                and task.hardware_version != self.settings.hardware_version
            ):
                raise ValueError(
                    f"Client '{self.settings.client_id}' has hardware_version "
                    f"'{self.settings.hardware_version}', requested "
                    f"'{task.hardware_version}'."
                )

            profile = self.flash_config.firmware_types.get(
                task.firmware_type.value
            )
            if profile is None:
                raise ValueError(
                    f"Unsupported firmware type '{task.firmware_type.value}'."
                )

            port_cfg = self.settings.serial_ports.get(profile.serial_target)
            if port_cfg is None:
                raise ValueError(
                    f"No serial port configured for '{profile.serial_target}'."
                )

            job_dir.mkdir(parents=True, exist_ok=True)
            primary_path = job_dir / Path(task.filename).name
            primary_path.write_bytes(base64.b64decode(task.binary_b64))
            validate_artifact(profile, primary_path)

            extra_path: Path | None = None
            if task.extra_binary_b64 and task.extra_filename:
                extra_path = job_dir / Path(task.extra_filename).name
                extra_path.write_bytes(base64.b64decode(task.extra_binary_b64))

            context = build_template_context(
                profile,
                primary_path,
                settings=self.settings,
                extra_binary_path=extra_path,
                flash_offset=task.flash_offset,
            )

            await self._publish_presence(
                ClientStatus.BUSY,
                current_job_id=task.job_id,
            )
            await self.broker.publish_job_state(
                JobStatusEvent(
                    job_id=task.job_id,
                    status=JobStatus.FLASHING,
                    client_id=self.settings.client_id,
                    timestamp=utc_now(),
                )
            )

            if profile.pre_commands:
                flash_parts.append(
                    await self.flasher.run_commands(
                        profile.pre_commands,
                        context=context,
                        timeout_seconds=profile.flash_timeout_seconds,
                    )
                )

            baud_rate = profile.baud_rate or port_cfg.baud_rate
            if profile.open_serial_before_flash:
                conn = await asyncio.to_thread(
                    self._serial_factory,
                    port_cfg.port,
                    baud_rate,
                )
                reader = AsyncSerialReader(conn)
                reader.reset_input_buffer()
                reader.start()

            flash_parts.append(
                await self.flasher.run_commands(
                    profile.commands,
                    context=context,
                    timeout_seconds=profile.flash_timeout_seconds,
                )
            )
            if extra_path is not None and profile.extra_file_commands:
                flash_parts.append(
                    await self.flasher.run_commands(
                        profile.extra_file_commands,
                        context=context,
                        timeout_seconds=profile.flash_timeout_seconds,
                    )
                )
            if profile.post_commands:
                flash_parts.append(
                    await self.flasher.run_commands(
                        profile.post_commands,
                        context=context,
                        timeout_seconds=profile.flash_timeout_seconds,
                    )
                )

            if not profile.open_serial_before_flash:
                conn = await asyncio.to_thread(
                    self._serial_factory,
                    port_cfg.port,
                    baud_rate,
                )
                reader = AsyncSerialReader(conn)
                reader.start()

            assert reader is not None
            flash_output = "\n".join(p for p in flash_parts if p)
            await self.broker.publish_job_state(
                JobStatusEvent(
                    job_id=task.job_id,
                    status=JobStatus.RUNNING,
                    client_id=self.settings.client_id,
                    flash_output=flash_output,
                    timestamp=utc_now(),
                )
            )

            timeout_sec = task.timeout_seconds
            runtime_sec = task.runtime_seconds
            if timeout_sec is None and runtime_sec is None:
                timeout_sec = self.settings.default_timeout_seconds

            async def emit_chunk(chunk: str) -> None:
                await self.broker.publish_job_chunk(
                    JobChunkEvent(
                        job_id=task.job_id,
                        client_id=self.settings.client_id,
                        chunk=chunk,
                        timestamp=utc_now(),
                    )
                )

            serial_output, reason = await capture_serial_output(
                reader,
                timeout_seconds=timeout_sec,
                runtime_seconds=runtime_sec,
                on_chunk=emit_chunk,
                stop_event=stop_event,
            )
            final_status = (
                JobStatus.CANCELLED
                if reason == CompletionReason.CANCELLED
                else JobStatus.COMPLETED
            )
            return JobDoneEvent(
                job_id=task.job_id,
                status=final_status,
                client_id=self.settings.client_id,
                completion_reason=reason,
                serial_output=serial_output,
                flash_output=flash_output,
                timestamp=utc_now(),
            )
        except FlashError as exc:
            logger.error("Flash error for job %s: %s", task.job_id, exc)
            combined = "\n".join(p for p in [*flash_parts, exc.output] if p)
            return JobDoneEvent(
                job_id=task.job_id,
                status=JobStatus.FAILED,
                client_id=self.settings.client_id,
                completion_reason=CompletionReason.FLASH_ERROR,
                flash_output=combined,
                error=str(exc),
                timestamp=utc_now(),
            )
        except Exception as exc:
            logger.exception("Error executing job %s", task.job_id)
            combined = "\n".join(p for p in flash_parts if p)
            return JobDoneEvent(
                job_id=task.job_id,
                status=JobStatus.FAILED,
                client_id=self.settings.client_id,
                completion_reason=CompletionReason.CLIENT_ERROR,
                flash_output=combined,
                error=str(exc),
                timestamp=utc_now(),
            )
        finally:
            if reader is not None:
                with contextlib.suppress(Exception):
                    await reader.close()
            shutil.rmtree(job_dir, ignore_errors=True)
