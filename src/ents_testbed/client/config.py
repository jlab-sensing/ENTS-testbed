"""Configuration models and loaders for the ENTS Testbed runner client."""

from __future__ import annotations

import os
import socket
from importlib import resources
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class SerialPortConfig(BaseModel):
    """Serial device configuration for a hardware MCU target."""

    port: str = Field(description="Device path such as `/dev/ents-stm32`.")
    baud_rate: int = Field(
        default=115200,
        gt=0,
        description="Console monitor baud rate.",
    )
    upload_baud: int = Field(
        default=460800,
        gt=0,
        description="Flash upload baud rate.",
    )


class FirmwareProfile(BaseModel):
    """Declarative flashing and serial monitoring profile for a target."""

    description: str = Field(
        default="",
        description="Human-readable profile description.",
    )
    serial_target: str = Field(
        default="stm32",
        description="Key into client `serial_ports` mapping.",
    )
    baud_rate: int = Field(
        default=115200,
        gt=0,
        description="Serial monitor baud rate.",
    )
    upload_baud: int | None = Field(
        default=None,
        gt=0,
        description="Optional upload baud override for flash commands.",
    )
    open_serial_before_flash: bool = Field(
        default=True,
        description=(
            "Open serial monitor before flashing (true for SWD/ST-Link, "
            "false when flashing shares the UART port)."
        ),
    )
    default_flash_offset: str | None = Field(
        default=None,
        description="Default hex flash offset for `.bin` images.",
    )
    extra_file_offset: str | None = Field(
        default=None,
        description="Default hex offset for optional secondary binaries.",
    )
    supported_extensions: list[str] = Field(
        default_factory=list,
        description="Allowed binary extensions (empty allows any suffix).",
    )
    flash_timeout_seconds: float = Field(
        default=120.0,
        gt=0.0,
        description="Maximum seconds permitted for flashing subprocesses.",
    )
    pre_commands: list[list[str] | str] = Field(
        default_factory=list,
        description="Commands run before opening serial or flashing.",
    )
    commands: list[list[str] | str] = Field(
        min_length=1,
        description="Primary flashing commands executed in order.",
    )
    extra_file_commands: list[list[str] | str] = Field(
        default_factory=list,
        description="Commands run when a secondary binary is supplied.",
    )
    post_commands: list[list[str] | str] = Field(
        default_factory=list,
        description="Optional commands run after flashing succeeds.",
    )


class FlashCommandsConfig(BaseModel):
    """Top-level flashing config mapping firmware type names to profiles."""

    firmware_types: dict[str, FirmwareProfile] = Field(
        min_length=1,
        description="Mapping of firmware type name to flashing profile.",
    )


def load_flash_commands(path: Path | None = None) -> FlashCommandsConfig:
    """Load declarative flashing commands from YAML or packaged defaults.

    Args:
        path: Optional explicit path to a flash commands YAML file.

    Returns:
        Validated :class:`FlashCommandsConfig`.

    Raises:
        FileNotFoundError: If ``path`` was specified and does not exist.
    """
    if path is not None:
        resolved = Path(path)
        if not resolved.is_file():
            raise FileNotFoundError(
                f"Flash commands config file not found: {resolved}"
            )
        raw = yaml.safe_load(resolved.read_text(encoding="utf-8")) or {}
        return FlashCommandsConfig.model_validate(raw)

    candidates = [
        Path.cwd() / "config" / "flash_commands.yaml",
        Path("/app/config/flash_commands.yaml"),
        Path(__file__).resolve().parents[3] / "config" / "flash_commands.yaml",
    ]
    for candidate in candidates:
        if candidate.is_file():
            raw = yaml.safe_load(candidate.read_text(encoding="utf-8")) or {}
            return FlashCommandsConfig.model_validate(raw)

    res = resources.files("ents_testbed.client").joinpath(
        "flash_commands.yaml"
    )
    raw = yaml.safe_load(res.read_text(encoding="utf-8")) or {}
    return FlashCommandsConfig.model_validate(raw)


def _default_serial_ports() -> dict[str, SerialPortConfig]:
    return {
        "stm32": SerialPortConfig(
            port="/dev/ttyUSB0",
            baud_rate=115200,
            upload_baud=115200,
        ),
        "esp32": SerialPortConfig(
            port="/dev/ttyUSB1",
            baud_rate=115200,
            upload_baud=460800,
        ),
    }


def _default_tool_vars() -> dict[str, str]:
    return {
        "openocd_cmd": "openocd",
        "tockloader_cmd": "tockloader",
        "esptool_cmd": "esptool",
    }


class ClientSettings(BaseSettings):
    """Runtime settings for the ENTS Testbed hardware runner client."""

    model_config = SettingsConfigDict(
        env_prefix="ENTS_TESTBED_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    rabbitmq_url: str = Field(
        default="amqp://guest:guest@localhost:5672/",
        description="AMQP/AMQPS connection URI for the RabbitMQ broker.",
    )
    client_id: str = Field(
        default_factory=socket.gethostname,
        description="Unique client identifier advertised via RabbitMQ.",
    )
    hardware_version: str = Field(
        default="3.0.0",
        description="User-configured ENTS board hardware version.",
    )
    flash_config_path: Path | None = Field(
        default=None,
        description="Optional path to custom `flash_commands.yaml`.",
    )
    stm32_port: str | None = Field(
        default=None,
        description="Convenience override for the STM32 serial port.",
    )
    esp32_port: str | None = Field(
        default=None,
        description="Convenience override for the ESP32 serial port.",
    )
    serial_ports: dict[str, SerialPortConfig] = Field(
        default_factory=_default_serial_ports,
        description="Mapping from target name (`stm32`, `esp32`) to ports.",
    )
    tool_vars: dict[str, str] = Field(
        default_factory=_default_tool_vars,
        description="Template variables for flashing executables.",
    )
    default_timeout_seconds: float | None = Field(
        default=5.0,
        gt=0.0,
        description="Fallback idle timeout when a task specifies neither.",
    )
    reconnect_initial_delay_seconds: float = Field(
        default=1.0,
        gt=0.0,
        description="Initial backoff delay before RabbitMQ reconnect.",
    )
    reconnect_max_delay_seconds: float = Field(
        default=30.0,
        gt=0.0,
        description="Maximum backoff delay between RabbitMQ reconnects.",
    )
    heartbeat_interval_seconds: float = Field(
        default=10.0,
        gt=0.0,
        description="Interval between RabbitMQ client heartbeats.",
    )
    work_dir: Path = Field(
        default=Path("/tmp/ents-testbed-client"),
        description="Scratch directory used during flashing.",
    )
    log_level: str = Field(
        default="INFO",
        description="Python logging level for the client process.",
    )

    @field_validator("stm32_port", "esp32_port", mode="before")
    @classmethod
    def _empty_str_to_none(cls, value: str | None) -> str | None:
        if isinstance(value, str) and not value.strip():
            return None
        return value

    @field_validator("hardware_version", "client_id")
    @classmethod
    def _non_empty(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("Value cannot be blank.")
        return stripped

    def apply_port_overrides(self) -> None:
        """Apply ``stm32_port`` and ``esp32_port`` convenience overrides."""
        if self.stm32_port:
            existing = self.serial_ports.get("stm32")
            self.serial_ports["stm32"] = SerialPortConfig(
                port=self.stm32_port,
                baud_rate=existing.baud_rate if existing else 115200,
                upload_baud=existing.upload_baud if existing else 115200,
            )
        if self.esp32_port:
            existing = self.serial_ports.get("esp32")
            self.serial_ports["esp32"] = SerialPortConfig(
                port=self.esp32_port,
                baud_rate=existing.baud_rate if existing else 115200,
                upload_baud=existing.upload_baud if existing else 460800,
            )


def load_client_settings(config_path: Path | None = None) -> ClientSettings:
    """Load client settings from YAML with environment variable overrides.

    Precedence order (highest to lowest): ``ENTS_TESTBED_*`` environment
    variables, YAML file settings, then model defaults.

    Args:
        config_path: Optional explicit path to a client YAML file.

    Returns:
        Validated :class:`ClientSettings`.

    Raises:
        FileNotFoundError: If ``config_path`` was specified and missing.
    """
    yaml_data: dict[str, Any] = {}
    candidate: Path | None = config_path
    if candidate is None:
        env_path = os.environ.get("ENTS_TESTBED_CLIENT_CONFIG")
        if env_path:
            candidate = Path(env_path)
        else:
            for default_path in (
                Path.cwd() / "config" / "client.yaml",
                Path("/app/config/client.yaml"),
            ):
                if default_path.is_file():
                    candidate = default_path
                    break

    if candidate is not None:
        if not candidate.is_file():
            raise FileNotFoundError(
                f"Client config file not found: {candidate}"
            )
        loaded = yaml.safe_load(candidate.read_text(encoding="utf-8")) or {}
        if not isinstance(loaded, dict):
            raise ValueError(
                f"Client config {candidate} must be a YAML mapping."
            )
        yaml_data = loaded

    env_settings = ClientSettings()
    merged: dict[str, Any] = dict(yaml_data)
    for field_name in ClientSettings.model_fields:
        if field_name in env_settings.model_fields_set:
            merged[field_name] = getattr(env_settings, field_name)

    settings = ClientSettings(**merged)
    settings.apply_port_overrides()
    return settings
