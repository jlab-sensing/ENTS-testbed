import asyncio
import time

import pytest

from ents_testbed.client.serial_monitor import (
    AsyncSerialReader,
    capture_serial_output,
)
from ents_testbed.models import CompletionReason


class FakeSerialConnection:
    def __init__(self, scripted_chunks: list[tuple[float, bytes]]) -> None:
        self._chunks = list(scripted_chunks)
        self.closed = False
        self.buffer_reset_count = 0

    def reset_input_buffer(self) -> None:
        self.buffer_reset_count += 1

    def read_available(self, size: int = 4096) -> bytes:
        if not self._chunks:
            time.sleep(0.02)
            return b""
        delay, payload = self._chunks.pop(0)
        if delay > 0:
            time.sleep(delay)
        return payload[:size]

    def close(self) -> None:
        self.closed = True


async def test_capture_idle_timeout_resets_on_incoming_data() -> None:
    conn = FakeSerialConnection(
        [
            (0.04, b"line 1\n"),
            (0.06, b"line 2\n"),
        ]
    )
    reader = AsyncSerialReader(conn)
    reader.reset_input_buffer()
    reader.start()
    seen: list[str] = []

    async def on_chunk(chunk: str) -> None:
        seen.append(chunk)

    t0 = time.monotonic()
    try:
        output, reason = await capture_serial_output(
            reader,
            timeout_seconds=0.12,
            on_chunk=on_chunk,
        )
    finally:
        await reader.close()

    elapsed = time.monotonic() - t0
    assert conn.buffer_reset_count == 1
    assert conn.closed is True
    assert reason == CompletionReason.TIMEOUT
    assert elapsed >= 0.20
    assert output == "line 1\nline 2\n"
    assert "".join(seen) == output


async def test_capture_runtime_ignores_silence_and_completes() -> None:
    conn = FakeSerialConnection([(0.02, b"boot\n")])
    reader = AsyncSerialReader(conn)
    reader.start()
    t0 = time.monotonic()
    try:
        output, reason = await capture_serial_output(
            reader,
            runtime_seconds=0.22,
        )
    finally:
        await reader.close()

    elapsed = time.monotonic() - t0
    assert reason == CompletionReason.RUNTIME
    assert elapsed >= 0.20
    assert "boot" in output


async def test_capture_timeout_and_runtime_whichever_fires_first() -> None:
    # Continuous data arrives faster than timeout_seconds -> hits runtime cap.
    busy_conn = FakeSerialConnection(
        [(0.04, f"tick {i}\n".encode()) for i in range(10)]
    )
    busy_reader = AsyncSerialReader(busy_conn)
    busy_reader.start()
    try:
        out_rt, reason_rt = await capture_serial_output(
            busy_reader,
            timeout_seconds=0.2,
            runtime_seconds=0.18,
        )
    finally:
        await busy_reader.close()
    assert reason_rt == CompletionReason.RUNTIME
    assert "tick 0" in out_rt

    # Silence outlasts timeout_seconds before runtime_seconds -> hits timeout.
    quiet_conn = FakeSerialConnection([(0.01, b"hello\n")])
    quiet_reader = AsyncSerialReader(quiet_conn)
    quiet_reader.start()
    try:
        out_to, reason_to = await capture_serial_output(
            quiet_reader,
            timeout_seconds=0.10,
            runtime_seconds=1.0,
        )
    finally:
        await quiet_reader.close()
    assert reason_to == CompletionReason.TIMEOUT
    assert "hello" in out_to


async def test_capture_stop_event_and_validation() -> None:
    conn = FakeSerialConnection([(0.02, b"running...\n")])
    reader = AsyncSerialReader(conn)
    reader.start()
    stop_event = asyncio.Event()

    async def cancel_soon() -> None:
        await asyncio.sleep(0.08)
        stop_event.set()

    stopper = asyncio.create_task(cancel_soon())
    try:
        output, reason = await capture_serial_output(
            reader,
            runtime_seconds=2.0,
            stop_event=stop_event,
        )
    finally:
        await stopper
        await reader.close()

    assert reason == CompletionReason.CANCELLED
    assert "running" in output

    empty_reader = AsyncSerialReader(FakeSerialConnection([]))
    with pytest.raises(ValueError, match="timeout_seconds or runtime_seconds"):
        await capture_serial_output(empty_reader)
