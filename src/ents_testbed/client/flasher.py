"""Subprocess command execution and declarative firmware flashing."""

from __future__ import annotations

import asyncio
import logging
import shlex
from pathlib import Path
from typing import Protocol

from ents_testbed.client.config import ClientSettings, FirmwareProfile

logger = logging.getLogger(__name__)


class FlashError(RuntimeError):
    """Raised when flashing a firmware artifact fails or times out."""

    def __init__(
        self,
        message: str,
        *,
        command: list[str],
        output: str = "",
    ) -> None:
        """Initialize a flash failure with command context and output.

        Args:
            message: Summary error description.
            command: Rendered command argv that failed.
            output: Captured stdout/stderr from the command.
        """
        super().__init__(message)
        self.command = command
        self.output = output


class CommandRunner(Protocol):
    """Protocol abstracting subprocess execution for flashing commands."""

    async def run(self, argv: list[str], *, timeout: float) -> tuple[int, str]:
        """Execute a command and return ``(returncode, combined_output)``."""


class SubprocessCommandRunner:
    """Async subprocess runner using ``create_subprocess_exec``."""

    async def run(self, argv: list[str], *, timeout: float) -> tuple[int, str]:
        """Execute ``argv`` with merged stdout/stderr and a timeout.

        Args:
            argv: Executable and argument tokens.
            timeout: Maximum runtime in seconds before killing the process.

        Returns:
            Tuple of ``(exit_code, decoded_output)``.
        """
        logger.debug("Executing command: %s", shlex.join(argv))
        proc = await asyncio.create_subprocess_exec(
            *argv,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.STDOUT,
        )
        try:
            stdout_bytes, _ = await asyncio.wait_for(
                proc.communicate(),
                timeout=timeout,
            )
        except TimeoutError:
            proc.kill()
            await proc.communicate()
            raise
        except asyncio.CancelledError:
            proc.kill()
            await proc.communicate()
            raise
        output = (
            stdout_bytes.decode("utf-8", errors="replace")
            if stdout_bytes
            else ""
        )
        return proc.returncode or 0, output


def build_template_context(
    profile: FirmwareProfile,
    binary_path: Path,
    *,
    settings: ClientSettings,
    extra_binary_path: Path | None = None,
    flash_offset: str | None = None,
) -> dict[str, str]:
    """Build placeholder substitutions for rendering flash commands.

    Args:
        profile: Declarative firmware flashing profile.
        binary_path: Local path to the primary firmware binary.
        settings: Client configuration providing ports and tools.
        extra_binary_path: Optional local path to a secondary artifact.
        flash_offset: Optional hex offset overriding profile defaults.

    Returns:
        Dictionary of placeholder keys to string values.
    """
    port_cfg = settings.serial_ports.get(profile.serial_target)
    upload_port = port_cfg.port if port_cfg else "/dev/ttyUSB0"
    monitor_baud = profile.baud_rate or (
        port_cfg.baud_rate if port_cfg else 115200
    )
    upload_baud = profile.upload_baud or (
        port_cfg.upload_baud if port_cfg else 460800
    )
    resolved_offset = (
        flash_offset or profile.default_flash_offset or "0x08000000"
    )
    program_target = (
        f"{binary_path} {resolved_offset}"
        if binary_path.suffix.lower() == ".bin"
        else str(binary_path)
    )

    context: dict[str, str] = {
        "binary": str(binary_path),
        "extra_binary": str(extra_binary_path) if extra_binary_path else "",
        "flash_offset": resolved_offset,
        "extra_flash_offset": profile.extra_file_offset or "",
        "program_target": program_target,
        "upload_port": upload_port,
        "monitor_port": upload_port,
        "baud_rate": str(monitor_baud),
        "upload_baud": str(upload_baud),
    }
    for key, value in settings.tool_vars.items():
        context[key] = value
    return context


def render_command(
    template: list[str] | str,
    context: dict[str, str],
) -> list[str]:
    """Render a command template into an argv list without a shell.

    Args:
        template: Argument list or command string split via ``shlex.split``.
        context: Placeholder substitution dictionary.

    Returns:
        Rendered argument list ready for ``create_subprocess_exec``.
    """
    tokens = (
        shlex.split(template) if isinstance(template, str) else list(template)
    )
    return [token.format(**context) for token in tokens]


def validate_artifact(profile: FirmwareProfile, binary_path: Path) -> None:
    """Validate that ``binary_path`` exists and matches allowed extensions.

    Args:
        profile: Firmware profile defining allowed file extensions.
        binary_path: Staged firmware binary path.

    Raises:
        ValueError: If the file is missing or has a disallowed suffix.
    """
    if not binary_path.is_file():
        raise ValueError(f"Firmware binary does not exist: {binary_path}")
    suffix = binary_path.suffix.lower()
    if profile.supported_extensions and suffix:
        allowed = {ext.lower() for ext in profile.supported_extensions}
        if suffix not in allowed:
            raise ValueError(
                f"Unsupported file extension '{suffix}'; "
                f"expected one of {sorted(allowed)}."
            )


class FirmwareFlasher:
    """Executes command sequences to flash firmware onto ENTS hardware."""

    def __init__(self, runner: CommandRunner | None = None) -> None:
        """Initialize the flasher with an optional custom command runner.

        Args:
            runner: Subprocess runner (defaults to
                :class:`SubprocessCommandRunner`).
        """
        self._runner: CommandRunner = runner or SubprocessCommandRunner()

    async def run_commands(
        self,
        commands: list[list[str] | str],
        *,
        context: dict[str, str],
        timeout_seconds: float,
    ) -> str:
        """Execute ordered command templates and return combined logs.

        Args:
            commands: Ordered command templates to execute.
            context: Template substitution dictionary.
            timeout_seconds: Timeout per command invocation.

        Returns:
            Combined stdout/stderr output from all executed commands.

        Raises:
            FlashError: If any command fails, times out, or cannot launch.
        """
        logs: list[str] = []
        for template in commands:
            argv = render_command(template, context)
            cmd_display = shlex.join(argv)
            try:
                returncode, output = await self._runner.run(
                    argv,
                    timeout=timeout_seconds,
                )
            except TimeoutError as exc:
                accumulated = "\n".join(logs)
                raise FlashError(
                    f"Flash command timed out after {timeout_seconds}s: "
                    f"{cmd_display}",
                    command=argv,
                    output=accumulated,
                ) from exc
            except OSError as exc:
                accumulated = "\n".join(logs)
                raise FlashError(
                    f"Failed to launch flash command '{cmd_display}': {exc}",
                    command=argv,
                    output=accumulated,
                ) from exc

            logs.append(f"$ {cmd_display}\n{output}".rstrip())
            if returncode != 0:
                accumulated = "\n".join(logs)
                raise FlashError(
                    f"Flash command failed with exit code {returncode}: "
                    f"{cmd_display}",
                    command=argv,
                    output=accumulated,
                )
        return "\n".join(logs)
