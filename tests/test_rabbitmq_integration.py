import asyncio
import os
import time
from pathlib import Path

import httpx
import pytest

from ents_testbed.broker import RabbitMQBroker
from ents_testbed.client.config import ClientSettings, load_flash_commands
from ents_testbed.client.runner import TestbedClient
from ents_testbed.models import CompletionReason, JobStatus
from ents_testbed.server.app import create_app
from ents_testbed.server.config import ServerSettings

RABBITMQ_URL = os.environ.get("ENTS_TESTBED_TEST_RABBITMQ_URL")


class _ScriptedSerial:
    def __init__(self, chunks: list[tuple[float, bytes]]) -> None:
        self._chunks = list(chunks)

    def reset_input_buffer(self) -> None:
        return None

    def read_available(self, size: int = 4096) -> bytes:
        if not self._chunks:
            time.sleep(0.02)
            return b""
        delay, payload = self._chunks.pop(0)
        if delay > 0:
            time.sleep(delay)
        return payload[:size]

    def close(self) -> None:
        return None


class _MockRunner:
    async def run(self, argv: list[str], *, timeout: float) -> tuple[int, str]:
        return 0, f"ok: {argv[0]}"


@pytest.mark.skipif(
    not RABBITMQ_URL,
    reason="ENTS_TESTBED_TEST_RABBITMQ_URL is not configured.",
)
async def test_live_rabbitmq_broker_end_to_end(tmp_path: Path) -> None:
    assert RABBITMQ_URL is not None
    app = create_app(
        ServerSettings(rabbitmq_url=RABBITMQ_URL, default_timeout_seconds=0.15)
    )
    client_broker = RabbitMQBroker(RABBITMQ_URL)
    tb_client = TestbedClient(
        ClientSettings(
            rabbitmq_url=RABBITMQ_URL,
            client_id=f"it-bench-{os.getpid()}",
            hardware_version="3.0.0",
            work_dir=tmp_path / "client-work",
        ),
        load_flash_commands(),
        broker=client_broker,
        command_runner=_MockRunner(),
        serial_factory=lambda p, b: _ScriptedSerial([(0.02, b"rmq-hello\n")]),
    )

    client_task = asyncio.create_task(tb_client.run_forever())
    try:
        async with app.router.lifespan_context(app):
            transport = httpx.ASGITransport(app=app)
            async with httpx.AsyncClient(
                transport=transport,
                base_url="http://testserver",
                timeout=15.0,
            ) as http:
                for _ in range(50):
                    resp = await http.get("/api/v1/clients")
                    if resp.json()["total"] >= 1:
                        break
                    await asyncio.sleep(0.1)

                stream_text = ""
                async with http.stream(
                    "POST",
                    "/api/v1/jobs",
                    headers={"Accept": "text/plain"},
                    data={
                        "firmware_type": "pio-stm32",
                        "client_id": tb_client.settings.client_id,
                        "timeout_seconds": "0.15",
                    },
                    files={
                        "file": (
                            "fw.elf",
                            b"ELF_RMQ",
                            "application/octet-stream",
                        )
                    },
                ) as res:
                    assert res.status_code == 200
                    job_id = res.headers["X-Job-Id"]
                    async for chunk in res.aiter_text():
                        stream_text += chunk

                assert "rmq-hello" in stream_text
                assert "status=completed" in stream_text

                job_data = (await http.get(f"/api/v1/jobs/{job_id}")).json()
                assert job_data["status"] == JobStatus.COMPLETED.value
                assert (
                    job_data["completion_reason"]
                    == CompletionReason.TIMEOUT.value
                )
    finally:
        tb_client.stop()
        await client_task
