#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

cd "${ROOT_DIR}/docs"

ARGS=(-b html . build/html)
if [ "${CI-}" = "true" ]; then
  ARGS=(-W --keep-going "${ARGS[@]}")
fi

uv run sphinx-build "${ARGS[@]}"
echo "Docs written to ${ROOT_DIR}/docs/build/html/index.html"
