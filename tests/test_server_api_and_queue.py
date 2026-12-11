from collections.abc import AsyncIterator

import httpx
import pytest

from ents_testbed.broker import InMemoryBroker
from ents_testbed.models import (
    ClientPresenceEvent,
    ClientStatus,
    FirmwareType,
    JobStatus,
    utc_now,
)
from ents_testbed.server.app import create_app
from ents_testbed.server.config import ServerSettings
from ents_testbed.server.service import TestbedService


@pytest.fixture
async def api_client() -> AsyncIterator[
    tuple[httpx.AsyncClient, InMemoryBroker]
]:
    broker = InMemoryBroker()
    settings = ServerSettings(
        max_upload_bytes=1024,
        api_token="user-secret",
        default_timeout_seconds=5.0,
    )
    app = create_app(settings, broker=broker)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://testserver",
        ) as client:
            yield client, broker


async def test_health_info_and_embedded_openapi_docs(
    api_client: tuple[httpx.AsyncClient, InMemoryBroker],
) -> None:
    client, _ = api_client
    health_resp = await client.get("/health")
    assert health_resp.status_code == 200
    body = health_resp.json()
    assert body["status"] == "ok"
    assert body["rabbitmq_connected"] is True

    info_resp = await client.get("/api/v1/info")
    assert info_resp.status_code == 200
    assert set(info_resp.json()["firmware_types"]) == {
        fw.value for fw in FirmwareType
    }

    for doc_path in ("/docs", "/redoc", "/openapi.json"):
        doc_resp = await client.get(doc_path)
        assert doc_resp.status_code == 200


async def test_auth_and_submission_validation(
    api_client: tuple[httpx.AsyncClient, InMemoryBroker],
) -> None:
    client, _ = api_client
    unauth = await client.get("/api/v1/jobs")
    assert unauth.status_code == 401

    wrong = await client.get(
        "/api/v1/jobs",
        headers={"Authorization": "Bearer nope"},
    )
    assert wrong.status_code == 403

    headers = {"Authorization": "Bearer user-secret"}

    empty_resp = await client.post(
        "/api/v1/jobs",
        headers=headers,
        data={"firmware_type": "pio-stm32", "stream": "false"},
        files={"file": ("fw.bin", b"", "application/octet-stream")},
    )
    assert empty_resp.status_code == 422

    bad_offset = await client.post(
        "/api/v1/jobs",
        headers=headers,
        data={
            "firmware_type": "pio-esp32",
            "flash_offset": "not-hex",
            "stream": "false",
        },
        files={"file": ("fw.bin", b"\x01\x02", "application/octet-stream")},
    )
    assert bad_offset.status_code == 422

    too_big = await client.post(
        "/api/v1/jobs",
        headers=headers,
        data={"firmware_type": "pio-stm32", "stream": "false"},
        files={"file": ("fw.bin", b"A" * 2048, "application/octet-stream")},
    )
    assert too_big.status_code == 413


async def test_queue_stop_delete_and_rabbitmq_stream_replay(
    api_client: tuple[httpx.AsyncClient, InMemoryBroker],
) -> None:
    client, broker = api_client
    headers = {"Authorization": "Bearer user-secret"}

    await broker.publish_client_presence(
        ClientPresenceEvent(
            client_id="bench-replay",
            hardware_version="3.0.0",
            status=ClientStatus.IDLE,
            supported_firmware_types=[fw.value for fw in FirmwareType],
            timestamp=utc_now(),
        )
    )

    create_resp = await client.post(
        "/api/v1/jobs",
        headers=headers,
        data={
            "firmware_type": "tock-app",
            "hardware_version": "3.0.0",
            "timeout_seconds": "4.0",
            "stream": "false",
        },
        files={"file": ("app.tab", b"TABDATA", "application/octet-stream")},
    )
    assert create_resp.status_code == 202
    job_id = create_resp.json()["job_id"]
    assert create_resp.headers["X-Job-Id"] == job_id
    assert create_resp.json()["status"] == JobStatus.QUEUED.value
    assert create_resp.json()["timeout_seconds"] == 4.0

    # New service instance sharing the same broker replays state from streams.
    restarted = TestbedService(ServerSettings(), broker=broker)
    await restarted.startup()
    try:
        replayed_job = await restarted.get_job(job_id)
        assert replayed_job.status == JobStatus.QUEUED
        assert replayed_job.filename == "app.tab"
        replayed_clients = await restarted.list_clients()
        assert len(replayed_clients) == 1
        assert replayed_clients[0].client_id == "bench-replay"
    finally:
        await restarted.shutdown()

    stop_resp = await client.post(
        f"/api/v1/jobs/{job_id}/stop",
        headers=headers,
    )
    assert stop_resp.status_code == 200
    assert stop_resp.json()["status"] == JobStatus.CANCELLED.value

    del_resp = await client.delete(
        f"/api/v1/jobs/{job_id}",
        headers=headers,
    )
    assert del_resp.status_code == 204

    missing = await client.get(f"/api/v1/jobs/{job_id}", headers=headers)
    assert missing.status_code == 404


async def test_listing_output_stream_and_cli_options(
    api_client: tuple[httpx.AsyncClient, InMemoryBroker],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ents_testbed.server import cli as server_cli

    client, broker = api_client
    headers = {"Authorization": "Bearer user-secret"}

    await broker.publish_client_presence(
        ClientPresenceEvent(
            client_id="bench-01",
            hardware_version="3.0.0",
            status=ClientStatus.IDLE,
            supported_firmware_types=[fw.value for fw in FirmwareType],
            timestamp=utc_now(),
        )
    )

    c_resp = await client.get("/api/v1/clients/bench-01", headers=headers)
    assert c_resp.status_code == 200
    assert c_resp.json()["client_id"] == "bench-01"
    missing_c = await client.get("/api/v1/clients/missing", headers=headers)
    assert missing_c.status_code == 404

    sub = await client.post(
        "/api/v1/jobs",
        headers=headers,
        data={"firmware_type": "pio-stm32", "stream": "false"},
        files={"file": ("fw.bin", b"FW", "application/octet-stream")},
    )
    job_id = sub.json()["job_id"]

    listed = await client.get("/api/v1/jobs", headers=headers)
    assert listed.status_code == 200
    assert listed.json()["total"] == 1

    plain = await client.get(f"/api/v1/jobs/{job_id}/output", headers=headers)
    assert plain.status_code == 200

    # Stop then verify GET /stream replays terminal state cleanly.
    await client.post(f"/api/v1/jobs/{job_id}/stop", headers=headers)
    sse_lines = ""
    async with client.stream(
        "GET",
        f"/api/v1/jobs/{job_id}/stream",
        headers=headers,
    ) as stream_res:
        assert stream_res.status_code == 200
        async for line in stream_res.aiter_lines():
            sse_lines += line + "\n"
            if "event: done" in sse_lines and line.startswith("data: "):
                break
    assert "cancelled" in sse_lines

    called: dict[str, object] = {}

    def fake_run(app: object, **kwargs: object) -> None:
        called["app"] = app
        called.update(kwargs)

    monkeypatch.setattr(server_cli.uvicorn, "run", fake_run)
    server_cli.main(
        [
            "--host",
            "127.0.0.1",
            "--port",
            "9123",
            "--rabbitmq-url",
            "amqp://u:p@rabbit:5672/",
        ]
    )
    assert called["host"] == "127.0.0.1"
    assert called["port"] == 9123
