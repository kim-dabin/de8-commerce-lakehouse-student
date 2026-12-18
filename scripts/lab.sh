#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
case "${1:-}" in
  check|plan|snapshots|versions|wait|refresh|s0[134]-*)
    echo "scripts/lab.sh는 Docker Compose 래퍼입니다. '$1'은 compose 명령이 아닙니다." >&2
    echo "4회차 조회는 저장소 맨 위 폴더에서: ./labs/session04/lab.sh check (1회차 키 조회·refresh는 ./labs/session01/lab.sh)" >&2
    exit 2 ;;
esac
if [[ -f .runtime/host.env ]]; then source .runtime/host.env; fi
exec docker compose "$@"
