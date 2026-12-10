import asyncio
import contextlib
import json
import time
from collections.abc import AsyncIterator
from pathlib import Path

import httpx
import pytest

from ents_testbed.broker import InMemoryBroker
from ents_testbed.client.config import ClientSettings, load_flash_commands
from ents_testbed.client.runner import TestbedClient
from ents_testbed.models import CompletionReason, JobStatus
from ents_testbed.server.app import create_app
from ents_testbed.server.config import ServerSettings


class RecordingCommandRunner:
    def __init__(
        self,
        *,
        fail_on: str | None = None,
        delay: float = 0.01,
    ) -> None:
        self.history: list[list[str]] = []
        self.fail_on = fail_on
        self.delay = delay

    async def run(self, argv: list[str], *, timeout: float) -> tuple[int, str]:
        self.history.append(argv)
        await asyncio.sleep(self.delay)
        if self.fail_on and any(self.fail_on in token for token in argv):
            return 1, f"simulated flash failure for {argv[0]}"
        return 0, f"flashed via {argv[0]}"


class ScriptedSerialConnection:
    def __init__(self, chunks: list[tuple[float, bytes]]) -> None:
        self._chunks = list(chunks)

    def reset_input_buffer(self) -> None:
        return None

    def read_available(self, size: int = 4096) -> bytes:
        if not self._chunks:
            time.sleep(0.02)
            return b""
        delay, data = self._chunks.pop(0)
        if delay > 0:
            time.sleep(delay)
        return data[:size]

    def close(self) -> None:
        return None


@pytest.fixture
async def broker_and_api() -> AsyncIterator[
    tuple[InMemoryBroker, httpx.AsyncClient]
]:
    broker = InMemoryBroker()
    settings = ServerSettings(default_timeout_seconds=0.15)
    app = create_app(settings, broker=broker)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://testserver",
            timeout=10.0,
        ) as http:
            yield broker, http


async def test_e2e_post_streams_sse_and_text_with_timeout_and_runtime(
    broker_and_api: tuple[InMemoryBroker, httpx.AsyncClient],
    tmp_path: Path,
) -> None:
    broker, http = broker_and_api
    runner = RecordingCommandRunner()
    call_index = 0
    transcripts = [
        [
            (0.01, b"Booting ENTS STM32...\n"),
            (0.02, b"Sensor read: 42\n"),
        ],
        [
            (0.01, b"ESP32 runtime tick 1\n"),
            (0.03, b"ESP32 runtime tick 2\n"),
        ],
    ]

    def serial_factory(port: str, baud: int) -> ScriptedSerialConnection:
        nonlocal call_index
        chunks = transcripts[call_index]
        call_index += 1
        return ScriptedSerialConnection(chunks)

    client_settings = ClientSettings(
        client_id="bench-stm32",
        hardware_version="3.0.0",
        work_dir=tmp_path / "client-work",
    )
    tb_client = TestbedClient(
        client_settings,
        load_flash_commands(),
        broker=broker,
        command_runner=runner,
        serial_factory=serial_factory,
    )
    client_task = asyncio.create_task(tb_client.run_forever())

    try:
        for _ in range(50):
            if (await http.get("/api/v1/clients")).json()["total"] == 1:
                break
            await asyncio.sleep(0.02)

        assert (await http.get("/api/v1/clients")).json()["clients"][0][
            "hardware_version"
        ] == "3.0.0"

        # 1. Default POST streams SSE back directly in the HTTP response body.
        sse_events: list[tuple[str, dict[str, object]]] = []
        async with http.stream(
            "POST",
            "/api/v1/jobs",
            data={
                "firmware_type": "tock-app",
                "hardware_version": "3.0.0",
                "timeout_seconds": "0.12",
            },
            files={
                "file": (
                    "app.tab",
                    b"TAB_BYTES",
                    "application/octet-stream",
                )
            },
        ) as resp:
            assert resp.status_code == 200
            job1_id = resp.headers["X-Job-Id"]
            current_event = "message"
            async for line in resp.aiter_lines():
                if line.startswith("event: "):
                    current_event = line.removeprefix("event: ").strip()
                elif line.startswith("data: "):
                    payload = json.loads(line.removeprefix("data: "))
                    sse_events.append((current_event, payload))
                    if current_event == "done":
                        break

        names = [name for name, _ in sse_events]
        assert "status" in names
        assert "output" in names
        assert names[-1] == "done"
        done_job = sse_events[-1][1]["job"]
        assert isinstance(done_job, dict)
        assert done_job["status"] == JobStatus.COMPLETED.value
        assert done_job["completion_reason"] == CompletionReason.TIMEOUT.value
        assert "Sensor read: 42" in str(done_job["serial_output"])
        assert any("erase-apps" in cmd for cmd in runner.history)

        stored = (await http.get(f"/api/v1/jobs/{job1_id}")).json()
        assert stored["status"] == JobStatus.COMPLETED.value
        assert "Booting ENTS STM32" in stored["serial_output"]

        # 2. POST with stream_format=text & runtime_seconds streams raw text.
        text_chunks: list[str] = []
        async with http.stream(
            "POST",
            "/api/v1/jobs",
            data={
                "firmware_type": "pio-esp32",
                "runtime_seconds": "0.15",
                "stream_format": "text",
            },
            files={
                "file": (
                    "firmware.bin",
                    b"ESP_BYTES",
                    "application/octet-stream",
                ),
                "extra_file": (
                    "littlefs.bin",
                    b"LFS_BYTES",
                    "application/octet-stream",
                ),
            },
        ) as text_resp:
            assert text_resp.status_code == 200
            job2_id = text_resp.headers["X-Job-Id"]
            async for chunk in text_resp.aiter_text():
                text_chunks.append(chunk)

        joined = "".join(text_chunks)
        assert "ESP32 runtime tick 1" in joined
        assert "status=completed reason=runtime" in joined
        assert any("0x350000" in cmd for cmd in runner.history)

        j2 = (await http.get(f"/api/v1/jobs/{job2_id}")).json()
        assert j2["completion_reason"] == CompletionReason.RUNTIME.value
    finally:
        tb_client.stop()
        with contextlib.suppress(asyncio.CancelledError):
            await client_task


async def test_e2e_hw_routing_flash_failure_and_queued_cancellation(
    broker_and_api: tuple[InMemoryBroker, httpx.AsyncClient],
    tmp_path: Path,
) -> None:
    broker, http = broker_and_api
    failing_runner = RecordingCommandRunner(fail_on="openocd")
    tb_client = TestbedClient(
        ClientSettings(
            client_id="bench-v3",
            hardware_version="3.0.0",
            work_dir=tmp_path / "work-v3",
        ),
        load_flash_commands(),
        broker=broker,
        command_runner=failing_runner,
        serial_factory=lambda p, b: ScriptedSerialConnection([]),
    )
    client_task = asyncio.create_task(tb_client.run_forever())

    try:
        for _ in range(50):
            if (await http.get("/api/v1/clients")).json()["total"] == 1:
                break
            await asyncio.sleep(0.02)

        # Target 4.0.0 stays queued in RabbitMQ when only 3.0.0 is online.
        v4_resp = await http.post(
            "/api/v1/jobs",
            data={
                "firmware_type": "pio-stm32",
                "hardware_version": "4.0.0",
                "stream": "false",
            },
            files={"file": ("fw.elf", b"ELF", "application/octet-stream")},
        )
        assert v4_resp.status_code == 202
        assert v4_resp.json()["status"] == JobStatus.QUEUED.value

        # Target 3.0.0 fails during OpenOCD and streams failure via text.
        text_out = ""
        async with http.stream(
            "POST",
            "/api/v1/jobs",
            headers={"Accept": "text/plain"},
            data={
                "firmware_type": "pio-stm32",
                "hardware_version": "3.0.0",
            },
            files={"file": ("fw.elf", b"ELF", "application/octet-stream")},
        ) as err_stream:
            assert err_stream.status_code == 200
            err_id = err_stream.headers["X-Job-Id"]
            async for chunk in err_stream.aiter_text():
                text_out += chunk

        assert "status=failed" in text_out
        assert "simulated flash failure" in text_out

        failed_job = (await http.get(f"/api/v1/jobs/{err_id}")).json()
        assert failed_job["status"] == JobStatus.FAILED.value
        assert (
            failed_job["completion_reason"]
            == CompletionReason.FLASH_ERROR.value
        )

        # Cancel queued job targeting 4.0.0 cleanly via HTTP.
        v4_id = v4_resp.json()["job_id"]
        stopped = await http.post(f"/api/v1/jobs/{v4_id}/stop")
        assert stopped.status_code == 200
        assert stopped.json()["status"] == JobStatus.CANCELLED.value
    finally:
        tb_client.stop()
        with contextlib.suppress(asyncio.CancelledError):
            await client_task
