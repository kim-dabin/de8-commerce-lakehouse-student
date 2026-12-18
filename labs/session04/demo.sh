#!/usr/bin/env bash
# 4회차 시연과 복습: 새 키의 환불을 세 번 바꾸고, Silver MERGE를 두 번 돌려 키당 한 행이 유지되는지 봐요.
# 실행마다 새 키(s04-날짜-시각)를 써요. 원천에는 그 키의 행만 넣고 바꿔요.
# MERGE는 공통 Silver 갱신(scripts/pipeline.py --silver-only)이라 Bronze에 쌓인 다른 키의 변경도 함께 반영돼요.
set -euo pipefail
cd "$(dirname "$0")/../.."
if [[ $# -gt 1 ]]; then
  echo 'Usage: demo.sh [s04-name-run]' >&2; exit 2
fi
namespace="${1:-s04-$(date -u +%Y%m%d-%H%M%S)}"
if [[ ! "$namespace" =~ ^s04-[a-z0-9-]{3,48}$ ]]; then
  echo 'Use a new key such as s04-my-run-1 (s04- followed by lowercase letters, numbers or hyphens)' >&2; exit 2
fi
psql() {
  ./scripts/lab.sh exec -T source-db psql -X -v ON_ERROR_STOP=1 -U source -d app -v "namespace=$namespace" "$@"
}
merge() {
  ./scripts/lab.sh exec -T runner python scripts/pipeline.py --silver-only
}

# The key pattern allows no quotes, so it is safe inside the SQL literal.
exists=$(psql -Atc "SELECT count(*) FROM orders WHERE order_id = '${namespace}-o1'" </dev/null)
if [[ "$exists" != "0" ]]; then
  echo "$namespace 키는 이미 있어요. 다른 키로 실행해요." >&2; exit 1
fi
echo "새 키: $namespace"

echo "1/5 주문·결제를 넣고, 환불을 20,000 → 30,000 → 25,000원으로 바꿔요. Bronze에 세 버전이 보일 때까지 기다려요."
psql < labs/session04/sql/demo-changes.sql
./labs/session04/lab.sh "$namespace" wait --table payments
./labs/session04/lab.sh "$namespace" wait --table refunds --events 3

echo
echo "2/5 MERGE 전이에요. 볼 곳: [refunds] Bronze 버전 세 줄(순위 1이 25000), Silver 행 (없음), plan의 이 키 insert."
./labs/session04/lab.sh "$namespace" versions
./labs/session04/lab.sh plan refunds

echo
echo "3/5 Silver MERGE 1회차예요. 볼 곳: [refunds] Silver 행 한 줄 25000, 'Silver가 순위 1 버전을 가짐: 예'."
merge
./labs/session04/lab.sh "$namespace" versions

echo
echo "4/5 같은 Bronze로 Silver MERGE를 한 번 더 돌려요."
merge

echo
echo "5/5 볼 곳: check의 refunds 줄이 키당 2행↑ 0, insert / update 0 / 0, snapshots 맨 위가 overwrite이고 added = deleted."
./labs/session04/lab.sh check
./labs/session04/lab.sh snapshots refunds --limit 3

echo
echo "Explorer 예제 '4회차 · demo.sh 사례 · s04- 키의 버전과 Silver 행'에서도 확인해요."
