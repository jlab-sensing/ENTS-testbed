#!/usr/bin/env bash
set -euo pipefail

if [ "${CI-}" = "true" ]; then
  uv run ruff check
else
  uv run ruff check --fix
fi
