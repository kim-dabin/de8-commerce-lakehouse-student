#!/usr/bin/env bash
# 5회차 시연과 복습: 새 키의 주문 한 건으로 Silver 갱신 → dbt build → Gold 금액 변화를 따라가요.
# 잘못된 정정(환불 합 > 결제)이 기존 테스트를 통과하는 것과, 규칙을 더하면 실패하는 것, 되돌리는 방법까지 봐요.
# 실행마다 새 키(s05-날짜-시각)를 써요. 기존 사례와 다른 키의 행은 건드리지 않아요.
set -euo pipefail
cd "$(dirname "$0")/../.."
if [[ $# -gt 1 ]]; then
  echo '사용법 (저장소 맨 위 폴더에서): ./labs/session05/demo.sh 또는 ./labs/session05/demo.sh s05-my-run-1' >&2; exit 2
fi
namespace="${1:-s05-$(date -u +%Y%m%d-%H%M%S)}"
if [[ ! "$namespace" =~ ^s05-[a-z0-9-]{3,48}$ || "$namespace" =~ -[opr][1-9]$ ]]; then
  echo "'$namespace'는 쓸 수 없는 키예요. s05- 뒤에 영문 소문자·숫자·하이픈으로 새 키를 정해요." >&2
  echo '예: ./labs/session05/demo.sh s05-my-run-1 (끝이 -o1·-r2처럼 끝나면 안 돼요. 키를 안 주면 실행 시각으로 정해요)' >&2
  exit 2
fi
psql() {
  ./scripts/lab.sh exec -T source-db psql -X -v ON_ERROR_STOP=1 -U source -d app -v "namespace=$namespace" "$@"
}
lab() {
  ./labs/session05/lab.sh "$@"
}
# Silver refresh (session 4 MERGE) and dbt build are run one after the other, like scripts/pipeline.py does.
silver() {
  local started=$SECONDS
  ./scripts/lab.sh exec -T runner python scripts/pipeline.py --silver-only
  echo "Silver 갱신 $((SECONDS - started))초"
}
build() {
  local started=$SECONDS status=0 log
  log=$(mktemp)
  ./scripts/lab.sh exec -T runner dbt build --project-dir dbt --profiles-dir dbt | tee "$log" || status=$?
  echo "dbt build $((SECONDS - started))초 · $(grep -o 'Done\. PASS=[0-9]* WARN=[0-9]* ERROR=[0-9]* SKIP=[0-9]*' "$log" | tail -1)"
  rm -f "$log"
  return $status
}

# The key pattern allows no quotes, so it is safe inside the SQL literal.
exists=$(psql -Atc "SELECT count(*) FROM orders WHERE order_id = '${namespace}-o1'" </dev/null)
if [[ "$exists" != "0" ]]; then
  echo "$namespace 키는 이미 있어요. 다른 키로 실행해요. 예: ./labs/session05/demo.sh ${namespace}-2" >&2; exit 1
fi
echo "새 키: $namespace"

echo
echo "1/5 주문·결제 100,000원과 부분 환불 두 건(20,000원·10,000원)을 넣고 Bronze에 보일 때까지 기다려요."
psql < labs/session05/sql/demo-order.sql
lab "$namespace" wait --table orders --suffix o1
lab "$namespace" wait --table payments --suffix p1
lab "$namespace" wait --table refunds --suffix r1
lab "$namespace" wait --table refunds --suffix r2

echo
echo "2/5 Silver만 갱신해요. dbt를 아직 실행하지 않았으니 Gold에는 이 주문이 없어요."
echo "    볼 곳: Silver core 세 줄이 (없음), 'Gold mart_order_settlement: (없음)', 다시 계산 net_paid 70,000."
silver
lab "$namespace" trace

echo
echo "3/5 dbt build로 Silver core와 Gold를 다시 만들고 테스트해요. 순결제액은 100,000 - 30,000 = 70,000원이에요."
echo "    볼 곳: 마지막 'dbt build … PASS=20 WARN=0 ERROR=0 SKIP=0', Gold 줄 net_paid 70,000, 판정 '같아요'."
build
lab "$namespace" trace

echo
echo "4/5 두 번째 환불을 90,000원으로 잘못 정정해요. 환불 합 110,000원 > 결제 100,000원인데 dbt 테스트는 모두 통과해요."
echo "    볼 곳: 'PASS=20'인데 Gold 줄이 refunded 110,000 · net_paid -10,000, 이어지는 rule의 'FAIL 1'."
psql < labs/session05/sql/demo-overrefund.sql
lab "$namespace" wait --table refunds --suffix r2 --events 2
silver
build
lab "$namespace" trace
echo "순결제액이 음수면 안 된다는 규칙은 dbt/tests에 없어요. 그 규칙을 더하면 어떻게 실패하는지 ./labs/session05/lab.sh rule로 봐요."
if lab rule; then
  echo "규칙이 통과했어요. 다른 주문이 같은 시각에 바뀌었는지 Explorer에서 확인해요." >&2
else
  echo "예상한 실패예요. 위 출력의 FAIL 줄과 실패한 행 수를 읽어요."
fi

echo
echo "5/5 잘못된 정정을 되돌려요. 두 번째 환불을 10,000원으로 다시 정정하고 Silver 갱신과 dbt build를 다시 해요."
echo "    볼 곳: Gold 줄 net_paid 70,000으로 돌아옴, 마지막 rule이 'PASS=1'."
psql < labs/session05/sql/demo-revert.sql
lab "$namespace" wait --table refunds --suffix r2 --events 3
silver
build
lab "$namespace" trace
lab rule

echo
echo "끝. 키 $namespace. Explorer 예제 '5회차 · 새 사례 · demo.sh가 만든 s05- 키'에서도 확인해요."
