# Configuration

## Server Environment Variables (`ENTS_TESTBED_*`)

| Variable | Default | Description |
| :--- | :--- | :--- |
| `ENTS_TESTBED_SERVER_HOST` | `0.0.0.0` | HTTP frontend bind address |
| `ENTS_TESTBED_SERVER_PORT` | `8000` | HTTP frontend bind port |
| `ENTS_TESTBED_RABBITMQ_URL` | `amqp://guest:guest@localhost:5672/` | RabbitMQ AMQP/AMQPS connection URI |
| `ENTS_TESTBED_MAX_UPLOAD_BYTES` | `33554432` | Maximum uploaded binary size (bytes) |
| `ENTS_TESTBED_DEFAULT_TIMEOUT_SECONDS` | `5.0` | Default idle timeout when neither timeout nor runtime is set |
| `ENTS_TESTBED_DEFAULT_RUNTIME_SECONDS` | unset | Optional default runtime when neither limit is set |
| `ENTS_TESTBED_CLIENT_OFFLINE_TIMEOUT_SECONDS` | `35.0` | Seconds without heartbeat before marking a client offline |
| `ENTS_TESTBED_JOB_STREAM_MAX_AGE` | `7D` | RabbitMQ `ents.job-events` stream retention age |
| `ENTS_TESTBED_JOB_STREAM_MAX_BYTES` | `536870912` | RabbitMQ `ents.job-events` max retained bytes |
| `ENTS_TESTBED_API_TOKEN` | unset | Optional Bearer token protecting user HTTP API routes |
| `ENTS_TESTBED_LOG_LEVEL` | `INFO` | Python logging verbosity |

## Client Configuration (`config/client.yaml` & Env Vars)

Client settings can be specified in `config/client.yaml` (or via `--config`) and
overridden by `ENTS_TESTBED_*` environment variables:

- `rabbitmq_url` / `ENTS_TESTBED_RABBITMQ_URL`: AMQP/AMQPS URL for the shared RabbitMQ broker
- `client_id` / `ENTS_TESTBED_CLIENT_ID`: Unique bench identifier (used for `ents.tasks.client.<id>`)
- `hardware_version` / `ENTS_TESTBED_HARDWARE_VERSION`: Connected ENTS board revision (e.g., `3.0.0`)
- `stm32_port` / `ENTS_TESTBED_STM32_PORT`: STM32 UART console path (e.g., `/dev/ents-stm32`)
- `esp32_port` / `ENTS_TESTBED_ESP32_PORT`: ESP32 UART flash/console path (e.g., `/dev/ents-esp32`)
- `default_timeout_seconds` / `ENTS_TESTBED_DEFAULT_TIMEOUT_SECONDS`: Client fallback idle timeout

## Extensible Flash Commands (`config/flash_commands.yaml`)

Each entry under `firmware_types` specifies `serial_target`, `baud_rate`,
`open_serial_before_flash`, optional `pre_commands`, `commands`, optional
`extra_file_commands`, and `post_commands`. New targets can be added without
modifying Python code by adding another profile block to
`config/flash_commands.yaml`.
