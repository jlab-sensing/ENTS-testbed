FROM python:3.12-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# System dependencies for ENTS-node-firmware (OpenOCD / ST-Link, ARM toolchain)
# and ENTS-tock (OpenOCD, ARM toolchain, USB/serial utilities).
RUN apt-get update && apt-get install -y --no-install-recommends \
    binutils-arm-none-eabi \
    build-essential \
    ca-certificates \
    curl \
    gcc-arm-none-eabi \
    git \
    libusb-1.0-0 \
    make \
    openocd \
    udev \
    usbutils \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml README.md LICENSE ./
COPY config ./config
COPY src ./src

# Globally install ents-testbed and flashing CLI tools into system Python.
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir ".[client]" platformio tockloader esptool \
    && mkdir -p /tmp/ents-testbed-client

ENTRYPOINT ["ents-testbed-client"]
