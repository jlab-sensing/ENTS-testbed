# Architecture

## Overview

ENTS Testbed separates request ingestion, durable storage/queueing, and physical
board execution across three services:

1. **RabbitMQ (`rabbitmq`)**: Acts as both the task queue and durable data store
   between the HTTP frontend and hardware runners. Uploaded binaries, job
   lifecycle history, live serial streams, cancellations, and client heartbeats
   all flow through and live in RabbitMQ—eliminating local SQLite or server
   disk artifact storage.
2. **HTTP Frontend (`ents-testbed-server`)**: A FastAPI service accepting
   firmware uploads over HTTP, publishing tasks into RabbitMQ, streaming live
   serial output directly back on the submitting `POST` response (or via
   `GET /api/v1/jobs/{job_id}/stream`), and projecting job/client state from
   RabbitMQ streams. Interactive Swagger/ReDoc documentation is served at `/docs`
   and `/redoc`.
3. **Hardware Client (`ents-testbed-client`)**: A Dockerized bench worker with
   USB and serial passthrough. It connects to RabbitMQ with channel-global
   `prefetch_count=1`, advertises its configured `hardware_version`, flashes
   received binaries onto local hardware, and publishes live serial chunks and
   completion metadata back into RabbitMQ.

## RabbitMQ Exchanges, Queues & Streams

- **`ents.tasks` (`direct`, durable)**:
  Routes uploaded tasks (containing base64 firmware payloads and run parameters)
  to `ents.tasks.client.<client_id>`, `ents.tasks.hw.<hardware_version>`, or
  `ents.tasks.any`. Each client consumes its matching queues under a single
  channel with `prefetch_count=1` (`global=true`) so one physical bench executes
  at most one job at a time.
- **`ents.events` (`topic`, durable)**:
  - `state.<job_id>` messages (`queued`, `flashing`, `running`, `done`,
    `deleted`) are persisted in the RabbitMQ stream queue **`ents.job-events`**
    (`x-queue-type: stream`).
  - `live.<job_id>` messages carry incremental serial output chunks.
  - Streaming HTTP handlers bind an exclusive auto-delete queue with `*.<job_id>`
    before publishing tasks so zero status or serial bytes are missed.
- **`ents.clients` (`fanout`, durable) -> `ents.client-events` (stream)**:
  Stores client registration, capabilities, and periodic heartbeats.
- **`ents.cancellations` (`fanout`) & `ents.control` (`topic`)**:
  Broadcasts job cancellation commands to skip queued work or stop active
  serial capture immediately.

## Flashing & Serial Capture Lifecycle

- **STM32 Targets (`pio-stm32`, `tock-kernel`, `tock-app`)**:
  Flashed over SWD via ST-Link (`openocd` or `tockloader --openocd`) while
  console output arrives on a separate UART adapter (`CP2102N`, 115200 baud).
  The serial monitor is opened and flushed before flashing
  (`open_serial_before_flash: true`) so early boot logs are preserved.
- **ESP32-C3 Targets (`pio-esp32`, `tock-esp32`)**:
  Flashed via `esptool` over the same UART device used for monitoring, so serial
  monitoring opens immediately after `--after hard-reset`
  (`open_serial_before_flash: false`).
- **Idle Timeout vs. Runtime**:
  Capture ends cleanly with status `completed` once `timeout_seconds` elapses
  with zero serial bytes received (`completion_reason: "timeout"`), or once
  `runtime_seconds` total execution duration completes
  (`completion_reason: "runtime"`).
