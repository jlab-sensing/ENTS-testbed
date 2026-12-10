# Usage Guide

## Running Locally with Docker Compose

Copy `.env.example` to `.env` (and optionally `config/client.example.yaml` to
`config/client.yaml`) and start RabbitMQ, the HTTP frontend, and a local client:

```bash
cp .env.example .env
docker compose up --build
```

FastAPI interactive API documentation is available immediately at:

- Swagger UI: `http://localhost:8000/docs`
- ReDoc: `http://localhost:8000/redoc`
- OpenAPI Schema: `http://localhost:8000/openapi.json`
- RabbitMQ Management UI (dev): `http://localhost:15672`

## Submitting Jobs via HTTP

### 1. Live Plain-Text Streaming on `POST` (Idle Timeout)

Stream serial logs directly back in the `POST` HTTP response and stop once the
board goes quiet for 5 seconds:

```bash
curl -N -X POST http://localhost:8000/api/v1/jobs \
  -H "Accept: text/plain" \
  -F "file=@.pio/build/stm32/firmware.elf" \
  -F "firmware_type=pio-stm32" \
  -F "hardware_version=3.0.0" \
  -F "timeout_seconds=5"
```

### 2. Live SSE Streaming on `POST` with Fixed Runtime

Run ESP32 firmware with an optional secondary LittleFS image for 15 seconds,
receiving Server-Sent Events (`status`, `output`, `done`):

```bash
curl -N -X POST http://localhost:8000/api/v1/jobs \
  -F "file=@.pio/build/esp32/firmware.bin" \
  -F "extra_file=@.pio/build/esp32/littlefs.bin" \
  -F "firmware_type=pio-esp32" \
  -F "runtime_seconds=15"
```

### 3. Combining Both Limits

When both `timeout_seconds` and `runtime_seconds` are provided, capture stops
cleanly on whichever limit is reached first (e.g., 3 seconds of silence OR 30
seconds maximum total runtime):

```bash
curl -N -X POST http://localhost:8000/api/v1/jobs \
  -H "Accept: text/plain" \
  -F "file=@build/app.tab" \
  -F "firmware_type=tock-app" \
  -F "timeout_seconds=3" \
  -F "runtime_seconds=30"
```

### 4. Asynchronous Enqueue (`stream=false`) & Later Subscription

Push a task into RabbitMQ and receive `202 Accepted` immediately:

```bash
JOB_ID=$(curl -s -X POST http://localhost:8000/api/v1/jobs \
  -F "file=@lora_e5_mini.bin" \
  -F "firmware_type=tock-kernel" \
  -F "runtime_seconds=10" \
  -F "stream=false" | python3 -c "import sys, json; print(json.load(sys.stdin)['job_id'])")

curl -N "http://localhost:8000/api/v1/jobs/${JOB_ID}/stream?format=text"
```

Stop a queued or running job at any time:

```bash
curl -X POST "http://localhost:8000/api/v1/jobs/${JOB_ID}/stop"
```

## Development Workflow

```bash
uv sync --all-extras --group dev --group docs
./scripts/lint.sh
./scripts/format.sh
./scripts/static_analysis.sh
./scripts/test.sh -v --cov=ents_testbed --cov-report=term-missing
./scripts/docs.sh
```
