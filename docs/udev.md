# Device udev Rules

Linux assigns dynamic kernel device names (`/dev/ttyUSB0`, `/dev/ttyUSB1`,
`/dev/ttyACM0`) in plug-in order across reboots. In hardware-in-the-loop benches
with both STM32 and ESP32 UART adapters connected, persistent `udev` symlinks
ensure `ENTS_TESTBED_STM32_PORT` and `ENTS_TESTBED_ESP32_PORT` always map to the
correct board.

## 1. Identify Connected Hardware IDs

Connect your ST-Link programmer and UART bridges, then inspect USB attributes on
the bench host:

```bash
lsusb
ls -l /dev/ttyUSB* /dev/ttyACM*
udevadm info -a -n /dev/ttyUSB0 | grep -E "idVendor|idProduct|serial|KERNELS"
udevadm info -a -n /dev/ttyACM0 | grep -E "idVendor|idProduct|serial|KERNELS"
```

Common USB identifiers used on ENTS benches:

| Hardware Device | Typical Node | Vendor ID | Product ID | Notes |
| :--- | :--- | :--- | :--- | :--- |
| Silicon Labs CP2102N USB-UART | `/dev/ttyUSB*` | `10c4` | `ea60` | Has unique `ATTRS{serial}` |
| WCH CH340 USB-UART | `/dev/ttyUSB*` | `1a86` | `7523` | Often lacks serial; match by `KERNELS` port |
| ESP32-C3 USB Serial/JTAG | `/dev/ttyACM*` | `303a` | `1001` | Built-in ESP32-C3 USB controller |
| STMicroelectronics STLINK-V3 | `/dev/bus/usb/*`, `/dev/ttyACM*` | `0483` | `3754` | SWD programmer + VCP |
| STMicroelectronics STLINK-V2.1 / V2 | `/dev/bus/usb/*` | `0483` | `374b` / `3748` | SWD programmer for OpenOCD |

## 2. Create Persistent udev Rules

Create `/etc/udev/rules.d/99-ents-testbed.rules` on the client host.

### Option A: Match by USB Serial Number (Recommended)

When both STM32 and ESP32 adapters expose unique `ATTRS{serial}` strings (for
example CP2102N bridges):

```text
# ENTS STM32 console UART (CP2102N)
SUBSYSTEM=="tty", ATTRS{idVendor}=="10c4", ATTRS{idProduct}=="ea60", \
  ATTRS{serial}=="fe18dcf14e87ed119ee029d7a603910e", \
  SYMLINK+="ents-stm32", GROUP="dialout", MODE="0660"

# ENTS ESP32 flash/console UART (second CP2102N or ESP32-C3 JTAG)
SUBSYSTEM=="tty", ATTRS{idVendor}=="10c4", ATTRS{idProduct}=="ea60", \
  ATTRS{serial}=="REPLACE_WITH_ESP32_SERIAL", \
  SYMLINK+="ents-esp32", GROUP="dialout", MODE="0660"

# ESP32-C3 native USB Serial/JTAG alternative:
# SUBSYSTEM=="tty", ATTRS{idVendor}=="303a", ATTRS{idProduct}=="1001", \
#   SYMLINK+="ents-esp32", GROUP="dialout", MODE="0660"

# ST-Link programmers (OpenOCD / tockloader SWD access)
SUBSYSTEM=="usb", ATTR{idVendor}=="0483", ATTR{idProduct}=="3754", \
  GROUP="plugdev", MODE="0660", TAG+="uaccess"
SUBSYSTEM=="usb", ATTR{idVendor}=="0483", ATTR{idProduct}=="374b", \
  GROUP="plugdev", MODE="0660", TAG+="uaccess"
SUBSYSTEM=="usb", ATTR{idVendor}=="0483", ATTR{idProduct}=="3748", \
  GROUP="plugdev", MODE="0660", TAG+="uaccess"
```

### Option B: Match by Physical USB Port (`KERNELS`)

If two USB-UART adapters share the same VID:PID and have identical or blank
serial numbers (common with CH340 adapters), match on the physical hub port
reported by `udevadm info -a -n /dev/ttyUSB0` (for example `1-2` vs `1-4`):

```text
SUBSYSTEM=="tty", ATTRS{idVendor}=="1a86", ATTRS{idProduct}=="7523", \
  KERNELS=="1-2", SYMLINK+="ents-stm32", GROUP="dialout", MODE="0660"
SUBSYSTEM=="tty", ATTRS{idVendor}=="1a86", ATTRS{idProduct}=="7523", \
  KERNELS=="1-4", SYMLINK+="ents-esp32", GROUP="dialout", MODE="0660"
```

## 3. Reload udev & Verify Symlinks

```bash
sudo udevadm control --reload-rules
sudo udevadm trigger
ls -l /dev/ents-stm32 /dev/ents-esp32
```

Verify that both symlinks resolve to their expected `/dev/ttyUSB*` or
`/dev/ttyACM*` character devices.

## 4. Use Symlinks with the Docker Client

The provided `docker-compose.yml` and `docker-compose.production.yml` mount
`/dev:/dev` along with USB/TTY character device cgroup rules (`166:*` CDC-ACM,
`188:*` USB serial converters, `189:*` USB bus devices). Set the client port
environment variables to point directly to the udev symlinks:

```bash
ENTS_TESTBED_STM32_PORT=/dev/ents-stm32
ENTS_TESTBED_ESP32_PORT=/dev/ents-esp32
```
