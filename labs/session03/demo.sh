#!/usr/bin/env bash
# 3회차 시연과 복습: 새 키로 환불 한 건을 넣고 checkpoint → commit → Bronze 조회까지 따라가요.
# 실행마다 새 키(s03-날짜-시각)를 써요. 기존 사례와 다른 키의 행은 건드리지 않아요.
set -euo pipefail
cd "$(dirname "$0")/../.."
if [[ $# -gt 1 ]]; then
  echo 'Usage: demo.sh [s03-name-run]' >&2; exit 2
fi
namespace="${1:-s03-$(date -u +%Y%m%d-%H%M%S)}"
if [[ ! "$namespace" =~ ^s03-[a-z0-9-]{3,48}$ ]]; then
  echo 'Use a new key such as s03-my-run-1 (s03- followed by lowercase letters, numbers or hyphens)' >&2; exit 2
fi
psql() {
  ./scripts/lab.sh exec -T source-db psql -X -v ON_ERROR_STOP=1 -U source -d app -v "namespace=$namespace" "$@"
}

# The key pattern allows no quotes, so it is safe inside the SQL literal.
exists=$(psql -Atc "SELECT count(*) FROM orders WHERE order_id = '${namespace}-o1'" </dev/null)
if [[ "$exists" != "0" ]]; then
  echo "$namespace 키는 이미 있어요. 다른 키로 실행해요." >&2; exit 1
fi
echo "새 키: $namespace"

echo "1/4 주문·결제를 한 트랜잭션으로 넣고 Bronze에 보일 때까지 기다려요."
psql < labs/session03/sql/demo-order.sql
./labs/session03/lab.sh "$namespace" wait --table payments

echo "2/4 지금 Flink checkpoint 이력이에요. 마지막 완료 checkpoint ID를 봐 두세요."
./labs/session03/lab.sh checkpoints --limit 3

echo "3/4 환불 20,000원 한 건을 넣고, 새 SELECT에 보일 때까지 1초마다 조회해요."
psql < labs/session03/sql/demo-refund.sql
./labs/session03/lab.sh "$namespace" wait --table refunds

echo "4/4 원천 → Debezium → Kafka → Flink → commit 구간별 시각이에요."
./labs/session03/lab.sh "$namespace" latency

echo "Explorer 예제 '3회차 · 새 사례 구간별 지연 · demo.sh가 만든 s03- 키'에서도 확인해요."
