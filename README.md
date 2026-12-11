# ENTS Testbed

Dockerized hardware-in-the-loop testbed powered by a **FastAPI HTTP frontend**,
**RabbitMQ** (acting as both the task queue and durable state/stream store), and
hardware bench runner clients for Environmental NeTworked Sensing (ENTS) boards.

Built with Python, tested with `pytest`, linted and formatted with `ruff`, type
checked with `ty`, and documented with Google-style docstrings using Sphinx.
Interactive HTTP API documentation is embedded in the FastAPI server at `/docs`
and `/redoc`.

## Overview

- **HTTP Frontend (`ents-testbed-server`)**:
  Accepts compiled firmware binaries (`pio-stm32`, `pio-esp32`, `tock-kernel`,
  `tock-app`, `tock-esp32`), pushes task messages (including firmware bytes) into
  RabbitMQ, and streams flashing status + live serial output directly back in
  the submitting HTTP `POST` response (SSE or plain text).
- **RabbitMQ Backbone**:
  Routes tasks to hardware benches by `client_id`, `hardware_version`, or `any`
  on durable AMQP queues (`ents.tasks.*`), retains job history and client
  heartbeats in RabbitMQ streams (`ents.job-events`, `ents.client-events`), and
  delivers live serial output chunks over `ents.events`.
- **Hardware Client (`ents-testbed-client`)**:
  Dockerized worker globally installed with flashing toolchains (`openocd`,
  `tockloader`, `esptool`, `platformio`, `gcc-arm-none-eabi`) and USB/serial
  hardware passthrough. Capture stops cleanly on serial inactivity
  (`timeout_seconds`) and/or total capture duration (`runtime_seconds`).

## Quickstart with Docker Compose

1. Configure environment variables:

   ```bash
   cp .env.example .env
   cp config/client.example.yaml config/client.yaml
   ```

2. Start RabbitMQ, the HTTP server, and the hardware client:

   ```bash
   docker compose up --build
   ```

3. Push firmware and stream serial logs directly back in the `POST` request:

   ```bash
   # Plain-text live stream, stopping 5s after serial output goes idle
   curl -N -X POST http://localhost:8000/api/v1/jobs \
     -H "Accept: text/plain" \
     -F "file=@.pio/build/stm32/firmware.elf" \
     -F "firmware_type=pio-stm32" \
     -F "hardware_version=3.0.0" \
     -F "timeout_seconds=5"

   # SSE stream running for a fixed 15s runtime
   curl -N -X POST http://localhost:8000/api/v1/jobs \
     -F "file=@.pio/build/esp32/firmware.bin" \
     -F "firmware_type=pio-esp32" \
     -F "runtime_seconds=15"
   ```

   Pass `-F "stream=false"` to receive `202 Accepted` JSON immediately and
   subscribe later via `GET /api/v1/jobs/{job_id}/stream`.

## Production & udev Setup

- Production Compose pulling pre-built GHCR images (`ghcr.io/jlab-sensing/ents-testbed-server` and `ghcr.io/jlab-sensing/ents-testbed-client`): see [docker-compose.production.yml](docker-compose.production.yml) and [docs/production.md](docs/production.md).
- Persistent `/dev/ents-stm32`, `/dev/ents-esp32`, and ST-Link `udev` rules: see [docs/udev.md](docs/udev.md).
- Customizing flash profiles: edit [config/flash_commands.yaml](config/flash_commands.yaml).

## Development

```bash
uv sync --all-extras --group dev --group docs
./scripts/lint.sh
./scripts/format.sh
./scripts/static_analysis.sh
./scripts/test.sh --cov=ents_testbed --cov-report=term-missing
./scripts/docs.sh
```
