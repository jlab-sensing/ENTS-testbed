"""Configuration settings for the ENTS Testbed HTTP frontend."""

from __future__ import annotations

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class ServerSettings(BaseSettings):
    """Runtime settings for the ENTS Testbed HTTP frontend.

    Values may be supplied via environment variables prefixed with
    ``ENTS_TESTBED_`` or via keyword arguments when instantiating
    :func:`~ents_testbed.server.app.create_app`.
    """

    model_config = SettingsConfigDict(
        env_prefix="ENTS_TESTBED_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    server_host: str = Field(
        default="0.0.0.0",
        description="Bind host address for the HTTP frontend.",
    )
    server_port: int = Field(
        default=8000,
        ge=1,
        le=65535,
        description="TCP port for the HTTP frontend.",
    )
    rabbitmq_url: str = Field(
        default="amqp://guest:guest@localhost:5672/",
        description="AMQP/AMQPS connection URI for RabbitMQ.",
    )
    max_upload_bytes: int = Field(
        default=32 * 1024 * 1024,
        ge=1,
        description="Maximum allowed uploaded binary size in bytes.",
    )
    default_timeout_seconds: float | None = Field(
        default=5.0,
        gt=0.0,
        description=(
            "Default serial idle timeout applied when neither timeout nor "
            "runtime is specified."
        ),
    )
    default_runtime_seconds: float | None = Field(
        default=None,
        gt=0.0,
        description=(
            "Optional default runtime applied when neither timeout nor "
            "runtime is specified."
        ),
    )
    client_offline_timeout_seconds: float = Field(
        default=35.0,
        gt=0.0,
        description="Seconds without a heartbeat before a client is offline.",
    )
    job_stream_max_age: str = Field(
        default="7D",
        description="RabbitMQ stream max-age retention for job state.",
    )
    job_stream_max_bytes: int = Field(
        default=536_870_912,
        ge=1,
        description="RabbitMQ stream max-bytes retention for job state.",
    )
    api_token: str | None = Field(
        default=None,
        description="Optional Bearer token protecting HTTP API endpoints.",
    )
    log_level: str = Field(
        default="INFO",
        description="Python logging level for the server process.",
    )

    @field_validator("api_token", mode="before")
    @classmethod
    def _empty_str_to_none(cls, value: str | None) -> str | None:
        if isinstance(value, str) and not value.strip():
            return None
        return value
