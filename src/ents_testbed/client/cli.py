"""CLI entrypoint for running the ENTS Testbed hardware runner client."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import logging
import signal
from pathlib import Path

from ents_testbed.client.config import (
    load_client_settings,
    load_flash_commands,
)
from ents_testbed.client.runner import TestbedClient


def main(argv: list[str] | None = None) -> None:
    """Parse client CLI options and connect to RabbitMQ.

    Args:
        argv: Optional argument list overriding ``sys.argv``.
    """
    parser = argparse.ArgumentParser(
        description="Run the ENTS Testbed hardware client."
    )
    parser.add_argument(
        "--config",
        type=Path,
        help="Path to client YAML configuration file.",
    )
    parser.add_argument(
        "--flash-config",
        type=Path,
        help="Path to flash_commands.yaml.",
    )
    parser.add_argument(
        "--rabbitmq-url",
        help="RabbitMQ AMQP connection URL.",
    )
    parser.add_argument(
        "--client-id",
        help="Unique identifier for this testbed client.",
    )
    parser.add_argument(
        "--hardware-version",
        help="Hardware version string to advertise.",
    )
    parser.add_argument(
        "--stm32-port",
        help="Serial device path for STM32 console.",
    )
    parser.add_argument(
        "--esp32-port",
        help="Serial device path for ESP32 flash/console.",
    )
    parser.add_argument(
        "--log-level",
        help="Logging level (DEBUG, INFO, WARNING, ERROR).",
    )
    args = parser.parse_args(argv)

    settings = load_client_settings(args.config)
    if args.flash_config is not None:
        settings.flash_config_path = args.flash_config
    if args.rabbitmq_url is not None:
        settings.rabbitmq_url = args.rabbitmq_url
    if args.client_id is not None:
        settings.client_id = args.client_id
    if args.hardware_version is not None:
        settings.hardware_version = args.hardware_version
    if args.stm32_port is not None:
        settings.stm32_port = args.stm32_port
    if args.esp32_port is not None:
        settings.esp32_port = args.esp32_port
    if args.log_level is not None:
        settings.log_level = args.log_level
    settings.apply_port_overrides()

    logging.basicConfig(
        level=getattr(logging, settings.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )

    flash_config = load_flash_commands(settings.flash_config_path)
    client = TestbedClient(settings, flash_config)

    async def _run() -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(NotImplementedError):
                loop.add_signal_handler(sig, client.stop)
        await client.run_forever()

    asyncio.run(_run())


if __name__ == "__main__":
    main()
