# ENTS Testbed

**ENTS Testbed** provides a Dockerized hardware-in-the-loop HTTP frontend,
RabbitMQ task/data backbone, and hardware runner client for flashing and
capturing serial output from Environmental NeTworked Sensing (ENTS) boards.

Interactive HTTP API documentation is served directly by the FastAPI server at
`/docs` (Swagger UI), `/redoc` (ReDoc), and `/openapi.json`.

## Supported Firmware Types

- `pio-stm32`: Bare-metal STM32WLE5JC firmware from `ENTS-node-firmware` (OpenOCD over ST-Link SWD)
- `pio-esp32`: ESP32-C3 co-processor firmware from `ENTS-node-firmware` (`esptool` over UART)
- `tock-kernel`: TockOS Rust kernel for `lora_e5_mini` from `jlab-sensing/tock` (OpenOCD over ST-Link SWD)
- `tock-app`: TockOS STM32 userspace applications (`.tab`) from `ENTS-tock` (`tockloader` via OpenOCD)
- `tock-esp32`: ESP32-C3 firmware from `ENTS-tock` (`esptool` over UART)

## Execution Stop Modes

Firmware execution finishes cleanly using two timing controls:

1. **Idle Timeout (`timeout_seconds`)**: Stops monitoring once no serial bytes
   are received for `x` consecutive seconds.
2. **Total Runtime (`runtime_seconds`)**: Stops monitoring once the specified
   total capture duration elapses.

Both parameters may be combined so capture stops on whichever condition triggers
first.

```{toctree}
:maxdepth: 2

architecture
usage
configuration
udev
production
api
```
