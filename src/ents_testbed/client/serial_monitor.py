"""Non-blocking serial monitor supporting idle timeout and runtime limits."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import threading
import time
from collections.abc import Awaitable, Callable
from typing import Protocol

import serial

from ents_testbed.models import CompletionReason

logger = logging.getLogger(__name__)


class SerialConnection(Protocol):
    """Protocol representing an open serial port connection."""

    def reset_input_buffer(self) -> None:
        """Discard any unread bytes queued in the RX buffer."""

    def read_available(self, size: int = 4096) -> bytes:
        """Read available bytes or wait briefly for incoming serial data."""

    def close(self) -> None:
        """Close the serial port cleanly."""


class PySerialConnection:
    """``pyserial`` implementation of :class:`SerialConnection`."""

    def __init__(
        self,
        port: str,
        baud_rate: int,
        *,
        timeout: float = 0.1,
    ) -> None:
        """Open a serial port at ``baud_rate`` in 8N1 mode.

        Args:
            port: Device path such as ``/dev/ents-stm32``.
            baud_rate: Serial baud rate.
            timeout: Read timeout in seconds so stop checks stay prompt.
        """
        self._serial = serial.Serial(
            port=port,
            baudrate=baud_rate,
            timeout=timeout,
        )

    def reset_input_buffer(self) -> None:
        """Discard buffered RX input."""
        self._serial.reset_input_buffer()

    def read_available(self, size: int = 4096) -> bytes:
        """Read buffered bytes (or wait up to ``timeout`` for at least one)."""
        waiting = int(self._serial.in_waiting)
        to_read = min(max(waiting, 1), size)
        return bytes(self._serial.read(to_read))

    def close(self) -> None:
        """Close the underlying ``serial.Serial`` handle."""
        if self._serial.is_open:
            self._serial.close()


SerialFactory = Callable[[str, int], SerialConnection]
ChunkCallback = Callable[[str], Awaitable[None]]


def default_serial_factory(port: str, baud_rate: int) -> SerialConnection:
    """Create a live :class:`PySerialConnection` for ``port`` and baud rate."""
    return PySerialConnection(port=port, baud_rate=baud_rate)


class AsyncSerialReader:
    """Thread-backed async serial reader feeding an ``asyncio.Queue``."""

    def __init__(self, conn: SerialConnection) -> None:
        """Wrap an open :class:`SerialConnection` for async consumption.

        Args:
            conn: Open serial connection instance.
        """
        self._conn = conn
        self._queue: asyncio.Queue[str | Exception | None] = asyncio.Queue()
        self._stop_flag = threading.Event()
        self._thread: threading.Thread | None = None
        self._loop: asyncio.AbstractEventLoop | None = None

    def reset_input_buffer(self) -> None:
        """Discard buffered input before starting the reader thread."""
        self._conn.reset_input_buffer()

    def start(self) -> None:
        """Start the background thread pumping serial chunks into the queue."""
        if self._thread is not None:
            return
        self._loop = asyncio.get_running_loop()
        self._thread = threading.Thread(target=self._reader_loop, daemon=True)
        self._thread.start()

    def _enqueue_threadsafe(self, item: str | Exception | None) -> None:
        """Enqueue a serial event on the asyncio loop if still open."""
        loop = self._loop
        if loop is None or loop.is_closed():
            return
        with contextlib.suppress(RuntimeError):
            loop.call_soon_threadsafe(self._queue.put_nowait, item)

    def _reader_loop(self) -> None:
        try:
            while not self._stop_flag.is_set():
                data = self._conn.read_available(4096)
                if data:
                    text = data.decode("utf-8", errors="replace")
                    self._enqueue_threadsafe(text)
        except Exception as exc:
            if not self._stop_flag.is_set():
                logger.warning("Serial read error: %s", exc)
                self._enqueue_threadsafe(exc)
        finally:
            self._enqueue_threadsafe(None)

    async def next_chunk(self, timeout: float | None = None) -> str | None:
        """Await the next decoded serial text chunk.

        Args:
            timeout: Optional timeout in seconds.

        Returns:
            Decoded text chunk, or ``None`` on EOF.

        Raises:
            TimeoutError: If ``timeout`` expires with no incoming data.
            RuntimeError: If the serial port raised an I/O error.
        """
        item = (
            await asyncio.wait_for(self._queue.get(), timeout=timeout)
            if timeout is not None
            else await self._queue.get()
        )
        if isinstance(item, Exception):
            raise RuntimeError(f"Serial communication error: {item}") from item
        return item

    async def drain_available(self) -> list[str]:
        """Collect all chunks already queued without blocking."""
        chunks: list[str] = []
        while not self._queue.empty():
            item = self._queue.get_nowait()
            if isinstance(item, str):
                chunks.append(item)
            elif isinstance(item, Exception):
                raise RuntimeError(
                    f"Serial communication error: {item}"
                ) from item
        return chunks

    async def close(self) -> None:
        """Signal the reader thread to stop, join it, and close the port."""
        self._stop_flag.set()
        if self._thread is not None:
            await asyncio.to_thread(self._thread.join, 2.0)
            self._thread = None
        await asyncio.to_thread(self._conn.close)


async def capture_serial_output(
    reader: AsyncSerialReader,
    *,
    timeout_seconds: float | None = None,
    runtime_seconds: float | None = None,
    on_chunk: ChunkCallback | None = None,
    stop_event: asyncio.Event | None = None,
) -> tuple[str, CompletionReason]:
    """Capture serial output bounded by idle timeout and/or total runtime.

    Execution finishes cleanly when whichever enabled limit expires first:
    ``timeout_seconds`` elapses with zero received serial bytes, or
    ``runtime_seconds`` total capture duration completes.

    Args:
        reader: Started :class:`AsyncSerialReader`.
        timeout_seconds: Idle silence timeout in seconds.
        runtime_seconds: Total execution runtime limit in seconds.
        on_chunk: Optional async callback invoked per serial chunk.
        stop_event: Optional cancellation event.

    Returns:
        Tuple of ``(captured_output, completion_reason)``.

    Raises:
        ValueError: If both ``timeout_seconds`` and ``runtime_seconds`` are
            ``None``.
    """
    if timeout_seconds is None and runtime_seconds is None:
        raise ValueError(
            "At least one of timeout_seconds or runtime_seconds is required."
        )

    chunks: list[str] = []
    start_time = time.monotonic()
    last_data_at = start_time
    runtime_deadline = (
        start_time + runtime_seconds if runtime_seconds is not None else None
    )
    stop_task = (
        asyncio.create_task(stop_event.wait())
        if stop_event is not None
        else None
    )

    async def _flush_remaining() -> None:
        for extra in await reader.drain_available():
            chunks.append(extra)
            if on_chunk is not None:
                await on_chunk(extra)

    reason = CompletionReason.EOF
    try:
        while True:
            if stop_event is not None and stop_event.is_set():
                reason = CompletionReason.CANCELLED
                break

            now = time.monotonic()
            candidates: list[tuple[float, CompletionReason]] = []
            if runtime_deadline is not None:
                candidates.append(
                    (runtime_deadline - now, CompletionReason.RUNTIME)
                )
            if timeout_seconds is not None:
                idle_rem = (last_data_at + timeout_seconds) - now
                candidates.append((idle_rem, CompletionReason.TIMEOUT))

            min_rem, expired_reason = min(candidates, key=lambda pair: pair[0])
            if min_rem <= 0.0:
                reason = expired_reason
                break

            read_task: asyncio.Task[str | None] = asyncio.create_task(
                reader.next_chunk(timeout=min_rem)
            )
            wait_tasks: set[asyncio.Task[object]] = {read_task}
            if stop_task is not None:
                wait_tasks.add(stop_task)

            done, _ = await asyncio.wait(
                wait_tasks,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if stop_task is not None and stop_task in done:
                read_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await read_task
                reason = CompletionReason.CANCELLED
                break

            try:
                chunk = await read_task
            except TimeoutError:
                now_after = time.monotonic()
                if (
                    runtime_deadline is not None
                    and now_after >= runtime_deadline
                ):
                    reason = CompletionReason.RUNTIME
                else:
                    reason = CompletionReason.TIMEOUT
                break

            if chunk is None:
                reason = CompletionReason.EOF
                break

            last_data_at = time.monotonic()
            chunks.append(chunk)
            if on_chunk is not None:
                await on_chunk(chunk)

        await _flush_remaining()
        return "".join(chunks), reason
    finally:
        if stop_task is not None and not stop_task.done():
            stop_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await stop_task
