#!/usr/bin/env bash
set -euo pipefail

if [ "${CI-}" = "true" ]; then
  uv run ruff format --check
else
  uv run ruff format
fi
