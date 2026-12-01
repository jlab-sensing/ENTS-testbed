# ENTS Testbed

Services are hosted with docker, and built with python. Follows best practices using pytest for unit tests, ruff for linting, and uv for package management. Use google style docstrings that are generated with sphinx, and generate API documentation for the http server.

## Server

HTTP webserver that accepts requests to flash the Environmental Networked Sensing board. Users can post requests to the server with compiled binaries that will be put into a queue and executed when the hardware becomes available. Users can request two types of uploads:
1. Tests, where the firmware is built using Unity test framework and returns the serial output once the test has completed.
2. Upload, where the firmware is uploaded with output returned for a minimum amount of time OR can run continuously until another request is received.

## Client

Client has all of the necessary dependencies installed for both ENTS-node-firmware and ENTS-tock. It hosts a docker service that has passthrough to the actual hardware. It connects to the server at a public facing endpoint and advertises the version of the hardware it has connected as configured by the user. There are configurations files that specify what commands to run when flashing each of the firmwares such that it can be expanded in the future. These are pulled from platformio for the esp32 and ents-node-firmware stm32. For tock pull the install command from tock repo Makefile.

## Types of binaries

Types of firmware:
- `pio-stm32`
- `pio-esp32`
- `tock-kernel`
- `tock-app`
- `tock-esp32`
