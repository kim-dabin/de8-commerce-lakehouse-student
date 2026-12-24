#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
case "${1:-}" in
  check|plan|snapshots|versions|wait|refresh|dag|compiled|test|rule|freshness|trace|s0[13456]-*|\
  incremental|full-refresh|compare|contract-break|contract-ok|lineage|history)
    echo "scripts/lab.sh는 Docker Compose 래퍼라서 $1 같은 회차 실습 명령을 받지 않습니다." >&2
    echo "4회차 조회는 저장소 맨 위 폴더에서: ./labs/session04/lab.sh check (1회차 키 조회·refresh는 ./labs/session01/lab.sh)" >&2
    echo "5회차 조회는 저장소 맨 위 폴더에서: ./labs/session05/lab.sh check (사용법: ./labs/session05/lab.sh)" >&2
    echo "6회차 실습은 저장소 맨 위 폴더에서: ./labs/session06/lab.sh incremental (사용법: ./labs/session06/lab.sh)" >&2
    exit 2 ;;
esac
if [[ -f .runtime/host.env ]]; then source .runtime/host.env; fi
exec docker compose "$@"
