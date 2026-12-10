#!/usr/bin/env bash
set -euo pipefail

uv run ty check --error-on-warning
