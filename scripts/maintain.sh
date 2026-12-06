#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
exec ./scripts/lab.sh exec -T runner python scripts/maintain.py "$@"
