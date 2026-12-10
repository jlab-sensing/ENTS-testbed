"""CLI entrypoint for running the ENTS Testbed HTTP frontend."""

from __future__ import annotations

import argparse
import logging

import uvicorn

from ents_testbed.server.app import create_app
from ents_testbed.server.config import ServerSettings


def main(argv: list[str] | None = None) -> None:
    """Parse server CLI options and launch Uvicorn.

    Args:
        argv: Optional argument list overriding ``sys.argv``.
    """
    parser = argparse.ArgumentParser(
        description="Run the ENTS Testbed HTTP frontend."
    )
    parser.add_argument(
        "--host",
        help="Bind address (overrides ENTS_TESTBED_SERVER_HOST).",
    )
    parser.add_argument(
        "--port",
        type=int,
        help="Bind port (overrides ENTS_TESTBED_SERVER_PORT).",
    )
    parser.add_argument(
        "--rabbitmq-url",
        help="RabbitMQ AMQP URL (overrides ENTS_TESTBED_RABBITMQ_URL).",
    )
    args = parser.parse_args(argv)

    settings = ServerSettings()
    if args.host is not None:
        settings.server_host = args.host
    if args.port is not None:
        settings.server_port = args.port
    if args.rabbitmq_url is not None:
        settings.rabbitmq_url = args.rabbitmq_url

    logging.basicConfig(
        level=getattr(logging, settings.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )

    app = create_app(settings)
    uvicorn.run(
        app,
        host=settings.server_host,
        port=settings.server_port,
        log_level=settings.log_level.lower(),
    )


if __name__ == "__main__":
    main()
