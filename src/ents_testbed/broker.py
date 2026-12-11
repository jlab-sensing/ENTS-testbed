"""RabbitMQ broker abstraction and in-memory test implementation."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any, Protocol

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message
from aio_pika.abc import (
    AbstractChannel,
    AbstractExchange,
    AbstractIncomingMessage,
    AbstractQueue,
    AbstractRobustConnection,
)

from ents_testbed.models import (
    ClientPresenceEvent,
    JobChunkEvent,
    JobEvent,
    JobTaskPayload,
    StopJobCommand,
    parse_job_event,
)

logger = logging.getLogger(__name__)

TASKS_EXCHANGE = "ents.tasks"
EVENTS_EXCHANGE = "ents.events"
CLIENTS_EXCHANGE = "ents.clients"
CONTROL_EXCHANGE = "ents.control"
CANCELLATIONS_EXCHANGE = "ents.cancellations"

TASK_QUEUE_ANY = "ents.tasks.any"
JOB_EVENTS_STREAM = "ents.job-events"
CLIENT_EVENTS_STREAM = "ents.client-events"
CANCELLATIONS_STREAM = "ents.job-cancellations"


def task_routing_key(
    hardware_version: str | None,
    client_id: str | None,
) -> str:
    """Compute the direct exchange routing key for a firmware job.

    Args:
        hardware_version: Optional ENTS board version target.
        client_id: Optional specific runner identifier.

    Returns:
        Routing key matching either a client, hardware version, or ``any``.
    """
    if client_id:
        return f"client.{client_id}"
    if hardware_version:
        return f"hw.{hardware_version}"
    return "any"


def task_queue_name(routing_key: str) -> str:
    """Return the durable RabbitMQ task queue name for a routing key.

    Args:
        routing_key: Routing key produced by :func:`task_routing_key`.

    Returns:
        Deterministic queue name under the ``ents.tasks.*`` namespace.
    """
    if routing_key == "any":
        return TASK_QUEUE_ANY
    return f"ents.tasks.{routing_key}"


@dataclass
class TaskDelivery:
    """Delivered task payload paired with manual ack/nack callbacks."""

    task: JobTaskPayload
    _ack_fn: Callable[[], Awaitable[None]]
    _nack_fn: Callable[[bool], Awaitable[None]]
    _settled: bool = field(default=False, init=False)

    async def ack(self) -> None:
        """Acknowledge successful processing of the delivered task."""
        if self._settled:
            return
        self._settled = True
        await self._ack_fn()

    async def nack(self, *, requeue: bool = True) -> None:
        """Reject the task, optionally returning it to RabbitMQ."""
        if self._settled:
            return
        self._settled = True
        await self._nack_fn(requeue)


class SubscriptionHandle(Protocol):
    """Async iterator handle for consuming transient broker events."""

    def __aiter__(self) -> AsyncIterator[Any]:
        """Yield decoded events until closed."""

    async def close(self) -> None:
        """Close the subscription and release broker resources."""


class ConsumerHandle(Protocol):
    """Lifecycle handle for a background queue/stream consumer."""

    async def close(self) -> None:
        """Cancel the consumer and close underlying channels."""


class TestbedBroker(Protocol):
    """Protocol abstracting RabbitMQ interactions for server and client."""

    async def connect(self) -> None:
        """Open connection(s) and declare core exchanges/streams."""

    async def close(self) -> None:
        """Close all channels and connections cleanly."""

    def is_connected(self) -> bool:
        """Return ``True`` when connected to the message broker."""

    async def publish_task(self, task: JobTaskPayload) -> None:
        """Publish a compiled firmware task payload to the task queue."""

    async def publish_job_state(self, event: JobEvent) -> None:
        """Publish a durable job lifecycle event to the job events stream."""

    async def publish_job_chunk(self, event: JobChunkEvent) -> None:
        """Publish a live serial output chunk for active subscribers."""

    async def publish_client_presence(
        self,
        event: ClientPresenceEvent,
    ) -> None:
        """Publish a hardware client registration or heartbeat event."""

    async def publish_stop_command(self, cmd: StopJobCommand) -> None:
        """Broadcast cancellation for a queued or running job."""

    async def subscribe_job(self, job_id: str) -> SubscriptionHandle:
        """Subscribe to all live and state events for ``job_id``."""

    async def consume_job_state_stream(
        self,
        callback: Callable[[JobEvent], Awaitable[None]],
    ) -> ConsumerHandle:
        """Replay historical job state events and tail new updates."""

    async def consume_live_chunks(
        self,
        callback: Callable[[JobChunkEvent], Awaitable[None]],
    ) -> ConsumerHandle:
        """Tail live serial chunks across jobs for API inspection."""

    async def consume_client_presence_stream(
        self,
        callback: Callable[[ClientPresenceEvent], Awaitable[None]],
    ) -> ConsumerHandle:
        """Replay and tail client heartbeat events from RabbitMQ."""

    async def consume_cancellations_stream(
        self,
        callback: Callable[[StopJobCommand], Awaitable[None]],
    ) -> ConsumerHandle:
        """Replay and tail job cancellation commands from RabbitMQ."""

    async def consume_control_commands(
        self,
        callback: Callable[[StopJobCommand], Awaitable[None]],
    ) -> ConsumerHandle:
        """Listen for real-time stop directives addressed to active jobs."""

    async def consume_tasks(
        self,
        *,
        client_id: str,
        hardware_version: str,
        handler: Callable[[TaskDelivery], Awaitable[None]],
    ) -> ConsumerHandle:
        """Consume firmware jobs compatible with ``client_id``/hardware."""


class _QueueSubscription:
    """Async iterator over decoded events arriving on a RabbitMQ queue."""

    def __init__(
        self,
        queue: AbstractQueue,
        channel: AbstractChannel,
    ) -> None:
        self._queue = queue
        self._channel = channel
        self._buffer: asyncio.Queue[JobEvent | None] = asyncio.Queue()
        self._consumer_tag: str | None = None
        self._closed = False

    async def start(self) -> None:
        async def _on_message(msg: AbstractIncomingMessage) -> None:
            async with msg.process(ignore_processed=True):
                try:
                    event = parse_job_event(msg.body)
                    await self._buffer.put(event)
                except Exception:
                    logger.warning("Ignoring malformed job event payload.")

        self._consumer_tag = await self._queue.consume(
            _on_message,
            no_ack=False,
        )

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        await self._buffer.put(None)
        if self._consumer_tag is not None:
            with contextlib.suppress(Exception):
                await self._queue.cancel(self._consumer_tag)
        with contextlib.suppress(Exception):
            await self._channel.close()

    def __aiter__(self) -> AsyncIterator[JobEvent]:
        return self._iterate()

    async def _iterate(self) -> AsyncIterator[JobEvent]:
        try:
            while True:
                item = await self._buffer.get()
                if item is None:
                    return
                yield item
        finally:
            await self.close()


class _RabbitConsumerHandle:
    """Cancels consumer tags and closes dedicated AMQP channels."""

    def __init__(
        self,
        channel: AbstractChannel,
        queues: list[tuple[AbstractQueue, str]],
    ) -> None:
        self._channel = channel
        self._queues = queues

    async def close(self) -> None:
        for queue, tag in self._queues:
            with contextlib.suppress(Exception):
                await queue.cancel(tag)
        with contextlib.suppress(Exception):
            await self._channel.close()


class RabbitMQBroker:
    """Production RabbitMQ broker implementation powered by ``aio-pika``."""

    def __init__(
        self,
        rabbitmq_url: str,
        *,
        job_stream_max_age: str = "7D",
        job_stream_max_bytes: int = 536_870_912,
        client_stream_max_age: str = "1D",
        client_stream_max_bytes: int = 52_428_800,
    ) -> None:
        """Configure RabbitMQ broker connection and stream retention limits.

        Args:
            rabbitmq_url: AMQP/AMQPS connection URI.
            job_stream_max_age: RabbitMQ stream retention window for job state.
            job_stream_max_bytes: Max bytes retained in job state stream.
            client_stream_max_age: Retention window for client heartbeats.
            client_stream_max_bytes: Max bytes retained in client stream.
        """
        self.rabbitmq_url = rabbitmq_url
        self.job_stream_max_age = job_stream_max_age
        self.job_stream_max_bytes = job_stream_max_bytes
        self.client_stream_max_age = client_stream_max_age
        self.client_stream_max_bytes = client_stream_max_bytes

        self._conn: AbstractRobustConnection | None = None
        self._pub_channel: AbstractChannel | None = None
        self._tasks_ex: AbstractExchange | None = None
        self._events_ex: AbstractExchange | None = None
        self._clients_ex: AbstractExchange | None = None
        self._control_ex: AbstractExchange | None = None
        self._cancellations_ex: AbstractExchange | None = None
        self._declared_queues: set[str] = set()
        self._pub_lock = asyncio.Lock()

    def is_connected(self) -> bool:
        """Return whether the underlying AMQP connection is open."""
        return self._conn is not None and not self._conn.is_closed

    async def connect(self) -> None:
        """Connect to RabbitMQ and declare core exchanges and stream queues."""
        if self.is_connected():
            return
        self._conn = await aio_pika.connect_robust(self.rabbitmq_url)
        self._pub_channel = await self._conn.channel()
        self._tasks_ex = await self._pub_channel.declare_exchange(
            TASKS_EXCHANGE,
            ExchangeType.DIRECT,
            durable=True,
        )
        self._events_ex = await self._pub_channel.declare_exchange(
            EVENTS_EXCHANGE,
            ExchangeType.TOPIC,
            durable=True,
        )
        self._clients_ex = await self._pub_channel.declare_exchange(
            CLIENTS_EXCHANGE,
            ExchangeType.FANOUT,
            durable=True,
        )
        self._control_ex = await self._pub_channel.declare_exchange(
            CONTROL_EXCHANGE,
            ExchangeType.TOPIC,
            durable=False,
        )
        self._cancellations_ex = await self._pub_channel.declare_exchange(
            CANCELLATIONS_EXCHANGE,
            ExchangeType.FANOUT,
            durable=True,
        )
        await self._ensure_task_queue(self._pub_channel, "any")

    async def close(self) -> None:
        """Close the publishing channel and RabbitMQ connection."""
        if self._pub_channel is not None:
            with contextlib.suppress(Exception):
                await self._pub_channel.close()
            self._pub_channel = None
        if self._conn is not None:
            with contextlib.suppress(Exception):
                await self._conn.close()
            self._conn = None
        self._declared_queues.clear()

    def _require_conn(self) -> AbstractRobustConnection:
        if self._conn is None or self._conn.is_closed:
            raise RuntimeError("RabbitMQBroker is not connected.")
        return self._conn

    async def _ensure_task_queue(
        self,
        channel: AbstractChannel,
        routing_key: str,
    ) -> AbstractQueue:
        assert self._tasks_ex is not None
        qname = task_queue_name(routing_key)
        queue = await channel.declare_queue(qname, durable=True)
        if qname not in self._declared_queues:
            await queue.bind(self._tasks_ex, routing_key=routing_key)
            self._declared_queues.add(qname)
        return queue

    async def publish_task(self, task: JobTaskPayload) -> None:
        """Publish a serialized firmware job payload into RabbitMQ."""
        assert self._pub_channel is not None
        assert self._tasks_ex is not None
        route = task_routing_key(task.hardware_version, task.client_id)
        msg = Message(
            body=task.model_dump_json().encode("utf-8"),
            content_type="application/json",
            delivery_mode=DeliveryMode.PERSISTENT,
            correlation_id=task.job_id,
        )
        async with self._pub_lock:
            await self._ensure_task_queue(self._pub_channel, route)
            await self._tasks_ex.publish(msg, routing_key=route)

    async def publish_job_state(self, event: JobEvent) -> None:
        """Publish a durable job lifecycle event on ``ents.events``."""
        assert self._events_ex is not None
        msg = Message(
            body=event.model_dump_json().encode("utf-8"),
            content_type="application/json",
            delivery_mode=DeliveryMode.PERSISTENT,
            correlation_id=event.job_id,
        )
        async with self._pub_lock:
            await self._events_ex.publish(
                msg,
                routing_key=f"state.{event.job_id}",
            )

    async def publish_job_chunk(self, event: JobChunkEvent) -> None:
        """Publish an ephemeral live serial output chunk for subscribers."""
        assert self._events_ex is not None
        msg = Message(
            body=event.model_dump_json().encode("utf-8"),
            content_type="application/json",
            delivery_mode=DeliveryMode.NOT_PERSISTENT,
            correlation_id=event.job_id,
        )
        async with self._pub_lock:
            await self._events_ex.publish(
                msg,
                routing_key=f"live.{event.job_id}",
            )

    async def publish_client_presence(
        self,
        event: ClientPresenceEvent,
    ) -> None:
        """Publish a hardware client heartbeat event to ``ents.clients``."""
        assert self._clients_ex is not None
        msg = Message(
            body=event.model_dump_json().encode("utf-8"),
            content_type="application/json",
            delivery_mode=DeliveryMode.PERSISTENT,
        )
        async with self._pub_lock:
            await self._clients_ex.publish(msg, routing_key="")

    async def publish_stop_command(self, cmd: StopJobCommand) -> None:
        """Broadcast a job cancellation command for queued and active jobs."""
        assert self._control_ex is not None
        assert self._cancellations_ex is not None
        body = cmd.model_dump_json().encode("utf-8")
        async with self._pub_lock:
            await self._cancellations_ex.publish(
                Message(
                    body=body,
                    content_type="application/json",
                    delivery_mode=DeliveryMode.PERSISTENT,
                ),
                routing_key="",
            )
            await self._control_ex.publish(
                Message(
                    body=body,
                    content_type="application/json",
                    delivery_mode=DeliveryMode.NOT_PERSISTENT,
                ),
                routing_key=f"job.{cmd.job_id}",
            )

    async def subscribe_job(self, job_id: str) -> SubscriptionHandle:
        """Bind an exclusive queue for live and state events of ``job_id``."""
        assert self._events_ex is not None
        conn = self._require_conn()
        channel = await conn.channel()
        queue = await channel.declare_queue(
            "",
            exclusive=True,
            auto_delete=True,
        )
        await queue.bind(self._events_ex, routing_key=f"*.{job_id}")
        sub = _QueueSubscription(queue, channel)
        await sub.start()
        return sub

    async def _consume_stream(
        self,
        *,
        stream_name: str,
        exchange: AbstractExchange,
        routing_key: str,
        max_age: str,
        max_bytes: int,
        callback: Callable[[bytes], Awaitable[None]],
    ) -> ConsumerHandle:
        conn = self._require_conn()
        channel = await conn.channel()
        await channel.set_qos(prefetch_count=200, global_=False)
        queue = await channel.declare_queue(
            stream_name,
            durable=True,
            arguments={
                "x-queue-type": "stream",
                "x-max-age": max_age,
                "x-max-length-bytes": max_bytes,
            },
        )
        await queue.bind(exchange, routing_key=routing_key)

        msg_count = int(queue.declaration_result.message_count or 0)
        delivered = 0
        replay_done = asyncio.Event()
        if msg_count == 0:
            replay_done.set()

        async def _on_message(msg: AbstractIncomingMessage) -> None:
            nonlocal delivered
            async with msg.process(ignore_processed=True):
                try:
                    await callback(msg.body)
                except Exception:
                    logger.exception(
                        "Error handling stream message from %s",
                        stream_name,
                    )
            delivered += 1
            if delivered >= msg_count:
                replay_done.set()

        tag = await queue.consume(
            _on_message,
            no_ack=False,
            arguments={"x-stream-offset": "first"},
        )
        if not replay_done.is_set():
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(replay_done.wait(), timeout=2.0)

        return _RabbitConsumerHandle(channel, [(queue, tag)])

    async def consume_job_state_stream(
        self,
        callback: Callable[[JobEvent], Awaitable[None]],
    ) -> ConsumerHandle:
        """Replay and tail durable job state events from RabbitMQ."""
        assert self._events_ex is not None

        async def _handle(body: bytes) -> None:
            await callback(parse_job_event(body))

        return await self._consume_stream(
            stream_name=JOB_EVENTS_STREAM,
            exchange=self._events_ex,
            routing_key="state.#",
            max_age=self.job_stream_max_age,
            max_bytes=self.job_stream_max_bytes,
            callback=_handle,
        )

    async def consume_live_chunks(
        self,
        callback: Callable[[JobChunkEvent], Awaitable[None]],
    ) -> ConsumerHandle:
        """Consume live serial output chunks across all active jobs."""
        assert self._events_ex is not None
        conn = self._require_conn()
        channel = await conn.channel()
        queue = await channel.declare_queue(
            "",
            exclusive=True,
            auto_delete=True,
        )
        await queue.bind(self._events_ex, routing_key="live.#")

        async def _on_message(msg: AbstractIncomingMessage) -> None:
            async with msg.process(ignore_processed=True):
                event = parse_job_event(msg.body)
                if isinstance(event, JobChunkEvent):
                    await callback(event)

        tag = await queue.consume(_on_message, no_ack=False)
        return _RabbitConsumerHandle(channel, [(queue, tag)])

    async def consume_client_presence_stream(
        self,
        callback: Callable[[ClientPresenceEvent], Awaitable[None]],
    ) -> ConsumerHandle:
        """Replay and tail client heartbeats from ``ents.client-events``."""
        assert self._clients_ex is not None

        async def _handle(body: bytes) -> None:
            await callback(ClientPresenceEvent.model_validate_json(body))

        return await self._consume_stream(
            stream_name=CLIENT_EVENTS_STREAM,
            exchange=self._clients_ex,
            routing_key="",
            max_age=self.client_stream_max_age,
            max_bytes=self.client_stream_max_bytes,
            callback=_handle,
        )

    async def consume_cancellations_stream(
        self,
        callback: Callable[[StopJobCommand], Awaitable[None]],
    ) -> ConsumerHandle:
        """Replay and tail job cancellations from RabbitMQ."""
        assert self._cancellations_ex is not None

        async def _handle(body: bytes) -> None:
            await callback(StopJobCommand.model_validate_json(body))

        return await self._consume_stream(
            stream_name=CANCELLATIONS_STREAM,
            exchange=self._cancellations_ex,
            routing_key="",
            max_age=self.client_stream_max_age,
            max_bytes=self.client_stream_max_bytes,
            callback=_handle,
        )

    async def consume_control_commands(
        self,
        callback: Callable[[StopJobCommand], Awaitable[None]],
    ) -> ConsumerHandle:
        """Listen for live stop directives on ``ents.control``."""
        assert self._control_ex is not None
        conn = self._require_conn()
        channel = await conn.channel()
        queue = await channel.declare_queue(
            "",
            exclusive=True,
            auto_delete=True,
        )
        await queue.bind(self._control_ex, routing_key="job.#")

        async def _on_message(msg: AbstractIncomingMessage) -> None:
            async with msg.process(ignore_processed=True):
                cmd = StopJobCommand.model_validate_json(msg.body)
                await callback(cmd)

        tag = await queue.consume(_on_message, no_ack=False)
        return _RabbitConsumerHandle(channel, [(queue, tag)])

    async def consume_tasks(
        self,
        *,
        client_id: str,
        hardware_version: str,
        handler: Callable[[TaskDelivery], Awaitable[None]],
    ) -> ConsumerHandle:
        """Consume compatible tasks sequentially with channel-wide QoS=1."""
        conn = self._require_conn()
        channel = await conn.channel()
        await channel.set_qos(prefetch_count=1, global_=True)

        routes = [
            f"client.{client_id}",
            f"hw.{hardware_version}",
            "any",
        ]
        bound_tags: list[tuple[AbstractQueue, str]] = []

        async def _on_message(msg: AbstractIncomingMessage) -> None:
            task = JobTaskPayload.model_validate_json(msg.body)

            async def _ack() -> None:
                await msg.ack()

            async def _nack(requeue: bool) -> None:
                await msg.nack(requeue=requeue)

            await handler(
                TaskDelivery(task=task, _ack_fn=_ack, _nack_fn=_nack)
            )

        for route in routes:
            queue = await self._ensure_task_queue(channel, route)
            tag = await queue.consume(_on_message, no_ack=False)
            bound_tags.append((queue, tag))

        return _RabbitConsumerHandle(channel, bound_tags)


# ---------------------------------------------------------------------------
# In-memory RabbitMQ-compatible test double (for fast isolated pytest suites)
# ---------------------------------------------------------------------------


class _InMemorySubscription:
    def __init__(self, on_close: Callable[[], None]) -> None:
        self.queue: asyncio.Queue[JobEvent | None] = asyncio.Queue()
        self._on_close = on_close
        self._closed = False

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._on_close()
        await self.queue.put(None)

    def __aiter__(self) -> AsyncIterator[JobEvent]:
        return self._iterate()

    async def _iterate(self) -> AsyncIterator[JobEvent]:
        try:
            while True:
                item = await self.queue.get()
                if item is None:
                    return
                yield item
        finally:
            await self.close()


@dataclass
class _InMemoryConsumerHandle:
    _close_fn: Callable[[], None]

    async def close(self) -> None:
        self._close_fn()


@dataclass
class _InMemoryWorker:
    routes: tuple[str, ...]
    handler: Callable[[TaskDelivery], Awaitable[None]]
    busy: bool = False
    active: bool = True


class InMemoryBroker:
    """In-memory async broker mirroring RabbitMQ semantics for unit tests."""

    def __init__(self) -> None:
        """Initialize empty exchanges, queues, and retained streams."""
        self._connected = False
        self._task_queues: dict[str, deque[JobTaskPayload]] = {}
        self._job_stream: list[JobEvent] = []
        self._client_stream: list[ClientPresenceEvent] = []
        self._cancel_stream: list[StopJobCommand] = []

        self._job_subs: dict[str, list[_InMemorySubscription]] = {}
        self._state_listeners: list[Callable[[JobEvent], Awaitable[None]]] = []
        self._live_listeners: list[
            Callable[[JobChunkEvent], Awaitable[None]]
        ] = []
        self._client_listeners: list[
            Callable[[ClientPresenceEvent], Awaitable[None]]
        ] = []
        self._cancel_listeners: list[
            Callable[[StopJobCommand], Awaitable[None]]
        ] = []
        self._control_listeners: list[
            Callable[[StopJobCommand], Awaitable[None]]
        ] = []
        self._workers: list[_InMemoryWorker] = []
        self._lock = asyncio.Lock()
        self._worker_tasks: set[asyncio.Task[None]] = set()

    def is_connected(self) -> bool:
        """Return whether the test broker is currently connected."""
        return self._connected

    async def connect(self) -> None:
        """Mark the in-memory broker connected."""
        self._connected = True

    async def close(self) -> None:
        """Cancel active dispatch tasks and clear connected flag."""
        self._connected = False
        for task in list(self._worker_tasks):
            task.cancel()
        self._worker_tasks.clear()
        for subs in list(self._job_subs.values()):
            for sub in list(subs):
                await sub.close()

    async def publish_task(self, task: JobTaskPayload) -> None:
        """Store task in its routed queue and trigger worker dispatch."""
        route = task_routing_key(task.hardware_version, task.client_id)
        async with self._lock:
            self._task_queues.setdefault(route, deque()).append(task)
            self._schedule_dispatch_locked()

    async def publish_job_state(self, event: JobEvent) -> None:
        """Append job state event to stream and notify live listeners."""
        async with self._lock:
            self._job_stream.append(event)
            subs = list(self._job_subs.get(event.job_id, ()))
            listeners = list(self._state_listeners)
        for sub in subs:
            await sub.queue.put(event)
        for listener in listeners:
            await listener(event)

    async def publish_job_chunk(self, event: JobChunkEvent) -> None:
        """Deliver live serial chunk to job subscribers and live listeners."""
        async with self._lock:
            subs = list(self._job_subs.get(event.job_id, ()))
            listeners = list(self._live_listeners)
        for sub in subs:
            await sub.queue.put(event)
        for listener in listeners:
            await listener(event)

    async def publish_client_presence(
        self,
        event: ClientPresenceEvent,
    ) -> None:
        """Append client heartbeat to client stream and notify listeners."""
        async with self._lock:
            self._client_stream.append(event)
            listeners = list(self._client_listeners)
        for listener in listeners:
            await listener(event)

    async def publish_stop_command(self, cmd: StopJobCommand) -> None:
        """Persist cancellation command and notify control listeners."""
        async with self._lock:
            self._cancel_stream.append(cmd)
            cancel_listeners = list(self._cancel_listeners)
            ctrl_listeners = list(self._control_listeners)
        for listener in cancel_listeners:
            await listener(cmd)
        for listener in ctrl_listeners:
            await listener(cmd)

    async def subscribe_job(self, job_id: str) -> SubscriptionHandle:
        """Create an isolated per-job event subscription."""

        def _remove() -> None:
            lst = self._job_subs.get(job_id)
            if lst and sub in lst:
                lst.remove(sub)

        sub = _InMemorySubscription(_remove)
        async with self._lock:
            self._job_subs.setdefault(job_id, []).append(sub)
        return sub

    async def consume_job_state_stream(
        self,
        callback: Callable[[JobEvent], Awaitable[None]],
    ) -> ConsumerHandle:
        """Replay existing job state events then stream new ones."""
        async with self._lock:
            backlog = list(self._job_stream)
            self._state_listeners.append(callback)
        for item in backlog:
            await callback(item)

        def _close() -> None:
            if callback in self._state_listeners:
                self._state_listeners.remove(callback)

        return _InMemoryConsumerHandle(_close)

    async def consume_live_chunks(
        self,
        callback: Callable[[JobChunkEvent], Awaitable[None]],
    ) -> ConsumerHandle:
        """Stream live serial chunks across jobs."""
        async with self._lock:
            self._live_listeners.append(callback)

        def _close() -> None:
            if callback in self._live_listeners:
                self._live_listeners.remove(callback)

        return _InMemoryConsumerHandle(_close)

    async def consume_client_presence_stream(
        self,
        callback: Callable[[ClientPresenceEvent], Awaitable[None]],
    ) -> ConsumerHandle:
        """Replay existing client heartbeats then stream new ones."""
        async with self._lock:
            backlog = list(self._client_stream)
            self._client_listeners.append(callback)
        for item in backlog:
            await callback(item)

        def _close() -> None:
            if callback in self._client_listeners:
                self._client_listeners.remove(callback)

        return _InMemoryConsumerHandle(_close)

    async def consume_cancellations_stream(
        self,
        callback: Callable[[StopJobCommand], Awaitable[None]],
    ) -> ConsumerHandle:
        """Replay existing cancellations then stream new ones."""
        async with self._lock:
            backlog = list(self._cancel_stream)
            self._cancel_listeners.append(callback)
        for item in backlog:
            await callback(item)

        def _close() -> None:
            if callback in self._cancel_listeners:
                self._cancel_listeners.remove(callback)

        return _InMemoryConsumerHandle(_close)

    async def consume_control_commands(
        self,
        callback: Callable[[StopJobCommand], Awaitable[None]],
    ) -> ConsumerHandle:
        """Register a listener for live control stop commands."""
        async with self._lock:
            self._control_listeners.append(callback)

        def _close() -> None:
            if callback in self._control_listeners:
                self._control_listeners.remove(callback)

        return _InMemoryConsumerHandle(_close)

    async def consume_tasks(
        self,
        *,
        client_id: str,
        hardware_version: str,
        handler: Callable[[TaskDelivery], Awaitable[None]],
    ) -> ConsumerHandle:
        """Register a single-flight hardware worker for matching queues."""
        worker = _InMemoryWorker(
            routes=(f"client.{client_id}", f"hw.{hardware_version}", "any"),
            handler=handler,
        )
        async with self._lock:
            self._workers.append(worker)
            self._schedule_dispatch_locked()

        def _close() -> None:
            worker.active = False
            if worker in self._workers:
                self._workers.remove(worker)

        return _InMemoryConsumerHandle(_close)

    def _schedule_dispatch_locked(self) -> None:
        for worker in self._workers:
            if not worker.active or worker.busy:
                continue
            for route in worker.routes:
                queue = self._task_queues.get(route)
                if queue:
                    task = queue.popleft()
                    worker.busy = True
                    run_task = asyncio.create_task(
                        self._deliver_to_worker(worker, route, task)
                    )
                    self._worker_tasks.add(run_task)
                    run_task.add_done_callback(self._worker_tasks.discard)
                    break

    async def _deliver_to_worker(
        self,
        worker: _InMemoryWorker,
        route: str,
        task: JobTaskPayload,
    ) -> None:
        async def _ack() -> None:
            async with self._lock:
                worker.busy = False
                self._schedule_dispatch_locked()

        async def _nack(requeue: bool) -> None:
            async with self._lock:
                if requeue:
                    self._task_queues.setdefault(route, deque()).appendleft(
                        task
                    )
                worker.busy = False
                self._schedule_dispatch_locked()

        delivery = TaskDelivery(task=task, _ack_fn=_ack, _nack_fn=_nack)
        try:
            await worker.handler(delivery)
        finally:
            if not delivery._settled:
                await delivery.nack(requeue=True)
