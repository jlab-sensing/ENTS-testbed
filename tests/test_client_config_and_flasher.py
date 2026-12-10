from pathlib import Path

import pytest

from ents_testbed.client import cli as client_cli
from ents_testbed.client.config import (
    ClientSettings,
    FirmwareProfile,
    load_client_settings,
    load_flash_commands,
)
from ents_testbed.client.flasher import (
    FirmwareFlasher,
    FlashError,
    SubprocessCommandRunner,
    build_template_context,
    render_command,
    validate_artifact,
)
from ents_testbed.models import FirmwareType


class FakeRunner:
    def __init__(
        self,
        responses: list[tuple[int, str]] | None = None,
    ) -> None:
        self.calls: list[tuple[list[str], float]] = []
        self._responses = list(responses or [])

    async def run(self, argv: list[str], *, timeout: float) -> tuple[int, str]:
        self.calls.append((argv, timeout))
        if self._responses:
            return self._responses.pop(0)
        return 0, "ok"


def test_default_flash_commands_include_all_five_firmware_types() -> None:
    cfg = load_flash_commands()
    expected = {fw.value for fw in FirmwareType}
    assert expected == set(cfg.firmware_types.keys())
    assert cfg.firmware_types["pio-stm32"].open_serial_before_flash is True
    assert cfg.firmware_types["tock-kernel"].open_serial_before_flash is True
    assert cfg.firmware_types["tock-app"].open_serial_before_flash is True
    assert cfg.firmware_types["pio-esp32"].open_serial_before_flash is False
    assert cfg.firmware_types["tock-esp32"].open_serial_before_flash is False


def test_custom_flash_commands_file_is_extensible(tmp_path: Path) -> None:
    custom_yaml = tmp_path / "custom_flash.yaml"
    custom_yaml.write_text(
        """
firmware_types:
  custom-nrf52:
    description: Custom Nordic target
    serial_target: stm32
    baud_rate: 115200
    commands:
      - ["nrfjprog", "--program", "{binary}", "--reset"]
""",
        encoding="utf-8",
    )
    cfg = load_flash_commands(custom_yaml)
    assert "custom-nrf52" in cfg.firmware_types
    assert cfg.firmware_types["custom-nrf52"].commands[0][0] == "nrfjprog"


def test_load_client_settings_env_overrides_yaml(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg_file = tmp_path / "client.yaml"
    cfg_file.write_text(
        """
rabbitmq_url: "amqp://user:pass@rabbit.example.org:5672/"
client_id: "yaml-client"
hardware_version: "2.2.3"
""",
        encoding="utf-8",
    )
    monkeypatch.setenv("ENTS_TESTBED_HARDWARE_VERSION", "3.1.0")
    monkeypatch.setenv("ENTS_TESTBED_STM32_PORT", "/dev/ents-stm32")

    settings = load_client_settings(cfg_file)
    assert settings.rabbitmq_url == "amqp://user:pass@rabbit.example.org:5672/"
    assert settings.client_id == "yaml-client"
    assert settings.hardware_version == "3.1.0"
    assert settings.serial_ports["stm32"].port == "/dev/ents-stm32"


def test_render_command_handles_pio_stm32_elf_and_bin_and_spaces(
    tmp_path: Path,
) -> None:
    cfg = load_flash_commands()
    settings = ClientSettings(hardware_version="3.0.0")
    profile = cfg.firmware_types["pio-stm32"]

    elf_path = tmp_path / "my build" / "firmware.elf"
    elf_ctx = build_template_context(profile, elf_path, settings=settings)
    elf_cmd = render_command(profile.commands[0], elf_ctx)
    assert elf_cmd[-1] == f"program {elf_path} verify reset; shutdown;"

    bin_path = tmp_path / "firmware.bin"
    bin_ctx = build_template_context(profile, bin_path, settings=settings)
    bin_cmd = render_command(profile.commands[0], bin_ctx)
    assert (
        bin_cmd[-1] == f"program {bin_path} 0x08000000 verify reset; shutdown;"
    )


def test_render_command_tock_kernel_and_app_and_esp32(
    tmp_path: Path,
) -> None:
    cfg = load_flash_commands()
    settings = ClientSettings(
        hardware_version="3.0.0",
        esp32_port="/dev/ttyUSB7",
    )
    settings.apply_port_overrides()

    kernel_profile = cfg.firmware_types["tock-kernel"]
    kernel_ctx = build_template_context(
        kernel_profile,
        tmp_path / "lora_e5_mini.bin",
        settings=settings,
    )
    kernel_cmd = render_command(kernel_profile.commands[0], kernel_ctx)
    assert "init; reset halt; program" in kernel_cmd[-1]
    assert "0x08000000; reset; shutdown" in kernel_cmd[-1]

    app_profile = cfg.firmware_types["tock-app"]
    app_ctx = build_template_context(
        app_profile,
        tmp_path / "app.tab",
        settings=settings,
    )
    pre_cmd = render_command(app_profile.pre_commands[0], app_ctx)
    install_cmd = render_command(app_profile.commands[0], app_ctx)
    assert pre_cmd[:2] == ["tockloader", "erase-apps"]
    assert install_cmd[:2] == ["tockloader", "install"]
    assert install_cmd[-1] == str(tmp_path / "app.tab")

    esp_profile = cfg.firmware_types["pio-esp32"]
    esp_ctx = build_template_context(
        esp_profile,
        tmp_path / "firmware.bin",
        settings=settings,
        extra_binary_path=tmp_path / "littlefs.bin",
    )
    esp_cmd = render_command(esp_profile.commands[0], esp_ctx)
    extra_cmd = render_command(esp_profile.extra_file_commands[0], esp_ctx)
    assert "/dev/ttyUSB7" in esp_cmd
    assert "0x10000" in esp_cmd
    assert "0x350000" in extra_cmd


def test_validate_artifact_checks_extension(tmp_path: Path) -> None:
    profile = FirmwareProfile(
        commands=[["echo", "{binary}"]],
        supported_extensions=[".tab"],
    )
    bad_file = tmp_path / "wrong.bin"
    bad_file.write_bytes(b"123")
    with pytest.raises(ValueError, match="Unsupported file extension"):
        validate_artifact(profile, bad_file)

    good_file = tmp_path / "app.tab"
    good_file.write_bytes(b"tab")
    validate_artifact(profile, good_file)


async def test_flasher_executes_and_raises_on_failure(
    tmp_path: Path,
) -> None:
    profile = FirmwareProfile(
        commands=[["cmd1", "{binary}"], ["cmd2", "{binary}"]]
    )
    ctx = {"binary": str(tmp_path / "fw.bin")}

    runner = FakeRunner([(0, "step 1 ok"), (0, "step 2 ok")])
    flasher = FirmwareFlasher(runner=runner)
    output = await flasher.run_commands(
        profile.commands,
        context=ctx,
        timeout_seconds=5.0,
    )
    assert "step 1 ok" in output
    assert "step 2 ok" in output
    assert len(runner.calls) == 2

    failing_runner = FakeRunner([(0, "step 1 ok"), (2, "probe disconnected")])
    failing_flasher = FirmwareFlasher(runner=failing_runner)
    with pytest.raises(FlashError, match="exit code 2") as exc_info:
        await failing_flasher.run_commands(
            profile.commands,
            context=ctx,
            timeout_seconds=5.0,
        )
    assert "probe disconnected" in exc_info.value.output


async def test_subprocess_runner() -> None:
    import sys

    sub_runner = SubprocessCommandRunner()
    rc, out = await sub_runner.run(
        [sys.executable, "-c", "print('hello-sub')"],
        timeout=5.0,
    )
    assert rc == 0
    assert "hello-sub" in out


def test_client_cli(monkeypatch: pytest.MonkeyPatch) -> None:
    captured: dict[str, object] = {}

    class DummyClient:
        def __init__(
            self, settings: ClientSettings, flash_cfg: object
        ) -> None:
            captured["settings"] = settings

        def stop(self) -> None:
            return None

        async def run_forever(self) -> None:
            captured["ran"] = True

    monkeypatch.setattr(client_cli, "TestbedClient", DummyClient)
    client_cli.main(
        [
            "--rabbitmq-url",
            "amqp://u:p@rmq:5672/",
            "--client-id",
            "cli-bench",
            "--hardware-version",
            "3.2.0",
            "--stm32-port",
            "/dev/ents-stm32",
            "--esp32-port",
            "/dev/ents-esp32",
            "--log-level",
            "DEBUG",
        ]
    )
    assert captured["ran"] is True
    cfg = captured["settings"]
    assert isinstance(cfg, ClientSettings)
    assert cfg.client_id == "cli-bench"
    assert cfg.hardware_version == "3.2.0"
    assert cfg.serial_ports["stm32"].port == "/dev/ents-stm32"
    assert cfg.serial_ports["esp32"].port == "/dev/ents-esp32"
