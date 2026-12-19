#!/usr/bin/env bash
# Read-only inspections for the session 5 review.
# Silver and Gold are read with SELECT; dbt only lists, compiles and tests. Nothing rebuilds a model or changes rows.
set -euo pipefail
cd "$(dirname "$0")/../.."
usage='사용법 (저장소 맨 위 폴더에서):
  ./labs/session05/lab.sh dag                              dbt가 아는 source·모델·테스트 목록
  ./labs/session05/lab.sh compiled mart_order_settlement   모델 하나가 Spark에 보내는 SQL
  ./labs/session05/lab.sh test                             테스트 15개만 다시 실행
  ./labs/session05/lab.sh rule                             추가 규칙 net_paid_not_negative 테스트
  ./labs/session05/lab.sh check                            모든 주문의 Gold를 Silver로 다시 계산해 대조
  ./labs/session05/lab.sh freshness                        층별 마지막 commit 시각
  ./labs/session05/lab.sh s01-demo-d trace                 주문 하나를 Silver → Silver core → Gold로 추적
  ./labs/session05/lab.sh s05-my-run-1 wait --table refunds --suffix r2 --events 2
표 대신 모든 필드를 보려면 끝에 --json을 붙여요(dag·check·freshness·trace·wait).'
models='dim_order fct_payment fct_refund mart_order_settlement mart_daily_settlement'
fail() {
  echo "$1" >&2
  [[ -n "${2:-}" ]] && echo "$2" >&2
  exit 2
}
[[ $# -gt 0 ]] || fail "$usage"
first="$1"
shift
dbt_args=(--project-dir dbt --profiles-dir dbt)
tool=(./scripts/lab.sh exec -T runner python labs/session05/gold_trace.py)
# Only --json is passed through to the read-only tool for the actions without a key.
json_only() {
  [[ $# -eq 0 || ( $# -eq 1 && "$1" == --json ) ]] || fail "'$first' 뒤에는 --json만 붙일 수 있어요." "$usage"
}
case "$first" in
  dag|check|freshness)
    json_only "$@"
    exec "${tool[@]}" "$first" "$@" ;;
  rule)
    [[ $# -eq 0 ]] || fail "rule 뒤에는 아무것도 붙이지 않아요." "$usage"
    exec "${tool[@]}" rule ;;
  compiled)
    [[ $# -eq 1 ]] || fail '모델 이름 하나를 넣어요. 예: ./labs/session05/lab.sh compiled mart_order_settlement' \
      "모델: $models"
    # lake.gold.mart_order_settlement, gold.mart_order_settlement and silver.dim_order also work.
    model="$1"
    model="${model#lake.}"; model="${model#gold.}"; model="${model#silver.}"
    [[ " $models " == *" $model "* ]] || fail "'$1'은 dbt 모델이 아니에요. 모델: $models" \
      '예: ./labs/session05/lab.sh compiled mart_order_settlement (Silver 현재 상태 orders·payments·refunds는 dbt 밖의 source라 컴파일할 SQL이 없어요)'
    exec ./scripts/lab.sh exec -T runner dbt compile "${dbt_args[@]}" --select "$model" ;;
  test)
    [[ $# -eq 0 ]] || fail "test 뒤에는 아무것도 붙이지 않아요. 모델을 다시 만들지 않고 테스트 15개를 모두 돌려요." "$usage"
    status=0
    ./scripts/lab.sh exec -T runner dbt test "${dbt_args[@]}" || status=$?
    echo
    if [[ $status -eq 0 ]]; then
      echo '테스트 통과: 마지막 Done 줄이 ERROR=0이면 모든 테스트가 0행이에요(공통 테스트는 15개, 내가 더한 테스트가 있으면 그만큼 더). 모델은 다시 만들지 않았어요.'
    else
      echo '테스트 실패: 위에서 "FAIL n" 줄의 테스트 이름과 n(어긴 행 수)을 봐요. 테스트 줄이 ERROR면 SQL이 실행되지 못한 거예요.'
    fi
    exit $status ;;
  trace|wait)
    fail "키를 먼저, 할 일을 뒤에 써요. 예: ./labs/session05/lab.sh s01-demo-d $first" ;;
esac
namespace="$first"
if [[ "$namespace" =~ ^s0[135]-[a-z0-9-]{3,48}-[opr][1-9]$ ]]; then
  fail "'$namespace'는 행 하나의 키예요. 끝의 ${namespace##*-}를 뗀 앞부분만 넣어요." \
    "예: ./labs/session05/lab.sh ${namespace%-*} trace"
fi
if [[ ! "$namespace" =~ ^s0[135]-[a-z0-9-]{3,48}$ ]]; then
  fail "'$namespace'는 할 일도 키도 아니에요. 키는 s01-demo-d, s05-my-run-1 같은 모양이에요(lake.gold.… 같은 테이블 이름이 아니에요)." "$usage"
fi
[[ $# -gt 0 ]] || fail "키 뒤에 할 일을 써요. 예: ./labs/session05/lab.sh $namespace trace"
action="$1"
shift
case "$action" in
  trace|wait)
    exec "${tool[@]}" "$action" "$namespace" "$@" ;;
  *) fail "키 뒤에는 trace 또는 wait만 와요. 예: ./labs/session05/lab.sh $namespace trace" ;;
esac
