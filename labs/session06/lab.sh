#!/usr/bin/env bash
# Session 6 tools. Part 1 (late changes, incremental) writes only rows of a new s06- key in the source and the lab
# table lake.session06.daily_settlement_incremental; order, refund and cancel then refresh Silver and run dbt build.
# Part 2 (contract, lineage) never changes the repository's dbt folder; contract-break works on a throwaway copy.
set -euo pipefail
cd "$(dirname "$0")/../.."
usage='사용법 (저장소 맨 위 폴더에서):
1부 · 소급 정정과 증분·재처리
  ./labs/session06/lab.sh s06-late-1 order        지난 날짜(2026-12-01) 주문·결제 100,000원을 넣고 Silver 갱신·dbt build
  ./labs/session06/lab.sh s06-late-1 refund       그 주문에 오늘 환불 30,000원을 넣고 2026-12-01 일별 Gold 전후 비교
  ./labs/session06/lab.sh s06-late-1 cancel       그 주문의 결제를 취소(cancelled)로 정정하고 전후 비교
  ./labs/session06/lab.sh s06-late-1 trace        주문 한 건과 그 날짜의 일별 Gold (조회만)
  ./labs/session06/lab.sh s06-late-1 history      그 날짜의 일별 Gold를 dbt 실행(snapshot)마다 (조회만)
  ./labs/session06/lab.sh incremental             증분 모델 실행(다시 볼 기간 3일) 뒤 전체 계산과 날짜별 대조
  ./labs/session06/lab.sh incremental --lookback 40   다시 볼 기간을 40일로 늘려 실행
  ./labs/session06/lab.sh full-refresh            증분 테이블을 처음부터 다시 만들고 대조 (incremental의 되돌리기)
  ./labs/session06/lab.sh compare                 증분 테이블과 전체 계산 대조만 (조회만)
2부 · dbt 계약과 계보
  ./labs/session06/lab.sh contract-break type     임시 복사본에서 fct_payment의 amount를 문자열로 바꿔 dbt run → 계약 실패
  ./labs/session06/lab.sh contract-break rename   임시 복사본에서 amount 열 이름을 바꿔 dbt run → 계약 실패
  ./labs/session06/lab.sh contract-ok             저장소 dbt/ 그대로 fct_payment를 dbt build (contract-break의 짝)
  ./labs/session06/lab.sh lineage fct_payment     모델 하나의 상류·하류·계약 열·테스트 (조회만)
표 대신 모든 필드를 보려면 끝에 --json을 붙여요(trace·history·compare·lineage).'
models='dim_order fct_payment fct_refund mart_order_settlement mart_daily_settlement'
fail() {
  echo "$1" >&2
  [[ -n "${2:-}" ]] && echo "$2" >&2
  exit 2
}
[[ $# -gt 0 ]] || fail "$usage"
first="$1"
shift
part1=(./scripts/lab.sh exec -T runner python labs/session06/late_changes.py)
part2=(./scripts/lab.sh exec -T runner python labs/session06/contract_lineage.py)
json_only() {
  [[ $# -eq 0 || ( $# -eq 1 && "$1" == --json ) ]] || fail "'$first' 뒤에는 --json만 붙일 수 있어요." "$usage"
}
case "$first" in
  compare)
    json_only "$@"
    exec "${part1[@]}" compare "$@" ;;
  incremental)
    if [[ $# -eq 0 ]]; then
      exec "${part1[@]}" incremental
    fi
    [[ $# -eq 2 && "$1" == --lookback && "$2" =~ ^[1-9][0-9]{0,2}$ ]] ||
      fail 'incremental 뒤에는 아무것도 없거나 --lookback 일수만 와요. 예: ./labs/session06/lab.sh incremental --lookback 40'
    exec "${part1[@]}" incremental --lookback "$2" ;;
  full-refresh)
    [[ $# -eq 0 ]] || fail 'full-refresh 뒤에는 아무것도 붙이지 않아요. 다시 볼 기간 없이 모든 날짜를 다시 만들어요.'
    exec "${part1[@]}" full-refresh ;;
  contract-break)
    [[ $# -eq 1 && ( "$1" == type || "$1" == rename ) ]] ||
      fail 'contract-break 뒤에는 type 또는 rename을 넣어요. 예: ./labs/session06/lab.sh contract-break type'
    exec "${part2[@]}" contract-break "$1" ;;
  contract-ok)
    [[ $# -eq 0 ]] || fail 'contract-ok 뒤에는 아무것도 붙이지 않아요.'
    exec "${part2[@]}" contract-ok ;;
  lineage)
    [[ $# -ge 1 ]] || fail '모델 이름 하나를 넣어요. 예: ./labs/session06/lab.sh lineage fct_payment' "모델: $models"
    typed="$1"
    model="$1"
    shift
    json_only "$@"
    # lake.silver.fct_payment, silver.fct_payment and gold.mart_daily_settlement also work.
    model="${model#lake.}"; model="${model#gold.}"; model="${model#silver.}"
    [[ " $models " == *" $model "* ]] || fail "'$typed'은 dbt 모델이 아니에요. 모델: $models" \
      '예: ./labs/session06/lab.sh lineage fct_payment (Silver 현재 상태 orders·payments·refunds는 dbt 밖의 source예요)'
    exec "${part2[@]}" lineage "$model" "$@" ;;
  order|refund|cancel|trace|history)
    fail "키를 먼저, 할 일을 뒤에 써요. 예: ./labs/session06/lab.sh s06-late-1 $first" ;;
esac
namespace="$first"
if [[ "$namespace" =~ ^s06-[a-z0-9-]{3,48}-[opr][1-9]$ ]]; then
  fail "'$namespace'는 행 하나의 키예요. 끝의 ${namespace##*-}를 뗀 앞부분만 넣어요." \
    "예: ./labs/session06/lab.sh ${namespace%-*} trace"
fi
if [[ ! "$namespace" =~ ^s06-[a-z0-9-]{3,48}$ ]]; then
  fail "'$namespace'는 할 일도 키도 아니에요. 키는 s06-late-1처럼 s06- 뒤에 영문 소문자·숫자·하이픈이에요." "$usage"
fi
[[ $# -gt 0 ]] || fail "키 뒤에 할 일을 써요. 예: ./labs/session06/lab.sh $namespace order"
action="$1"
shift
case "$action" in
  trace|history)
    json_only "$@"
    exec "${part1[@]}" "$action" "$namespace" "$@" ;;
  order|refund|cancel)
    [[ $# -eq 0 ]] || fail "$action 뒤에는 아무것도 붙이지 않아요." ;;
  *) fail "키 뒤에는 order, refund, cancel, trace, history만 와요. 예: ./labs/session06/lab.sh $namespace order" ;;
esac

psql() {
  ./scripts/lab.sh exec -T source-db psql -X -q -v ON_ERROR_STOP=1 -U source -d app -v "namespace=$namespace" "$@"
}
# The key pattern allows no quotes, so it is safe inside the SQL literal.
value() {
  psql -Atc "$1" </dev/null
}
wait_bronze() {
  "${part1[@]}" wait "$namespace" "$@"
}
# Silver refresh (session 4 MERGE) and dbt build, one after the other like scripts/pipeline.py.
# The dbt log is kept short: the Done line, or the last lines when something failed.
refresh() {
  local started=$SECONDS status=0 log
  log=$(mktemp)
  ./scripts/lab.sh exec -T runner python scripts/pipeline.py --silver-only >/dev/null
  echo "Silver 갱신 $((SECONDS - started))초"
  started=$SECONDS
  ./scripts/lab.sh exec -T runner dbt build --project-dir dbt --profiles-dir dbt --no-use-colors >"$log" 2>&1 ||
    status=$?
  echo "dbt build $((SECONDS - started))초 · $(grep -o 'Done\. PASS=[0-9]* WARN=[0-9]* ERROR=[0-9]* SKIP=[0-9]*' "$log" | tail -1)"
  if [[ $status -ne 0 ]]; then
    tail -n 30 "$log" >&2
    echo 'dbt build가 실패했어요. 위 ERROR·FAIL 줄을 봐요.' >&2
  fi
  rm -f "$log"
  return $status
}
orders=$(value "SELECT count(*) FROM orders WHERE order_id = '${namespace}-o1'")
case "$action" in
  order)
    if [[ "$orders" != 0 ]]; then
      fail "$namespace 키는 이미 있어요. 다른 키로 넣어요. 예: ./labs/session06/lab.sh ${namespace}-2 order" \
        "이미 넣은 주문은 ./labs/session06/lab.sh $namespace trace 로 봐요."
    fi
    echo "지난 날짜 주문을 넣어요: ${namespace}-o1 (2026-12-01 03:00 UTC = 한국 시각 12:00), 결제 ${namespace}-p1 100,000원"
    psql < labs/session06/sql/late-order.sql
    wait_bronze --table orders --suffix o1
    wait_bronze --table payments --suffix p1
    refresh
    "${part1[@]}" trace "$namespace" ;;
  refund|cancel)
    [[ "$orders" == 1 ]] || fail "${namespace}-o1이 원천에 없어요. 먼저 ./labs/session06/lab.sh $namespace order"
    if [[ "$action" == refund ]]; then
      [[ "$(value "SELECT count(*) FROM refunds WHERE refund_id = '${namespace}-r1'")" == 0 ]] ||
        fail "${namespace}-r1 환불은 이미 넣었어요. 새 키로 처음부터 해요. 예: ./labs/session06/lab.sh ${namespace}-2 order"
    else
      [[ "$(value "SELECT status FROM payments WHERE payment_id = '${namespace}-p1'")" == success ]] ||
        fail "${namespace}-p1 결제는 이미 취소했어요. 새 키로 처음부터 해요. 예: ./labs/session06/lab.sh ${namespace}-2 order"
    fi
    before=$("${part1[@]}" snapshot)
    [[ "$before" =~ ^-?[0-9]+$ ]] || fail '일별 Gold snapshot을 읽지 못했어요. ./scripts/lab.sh ps 로 spark가 떠 있는지 봐요.'
    if [[ "$action" == refund ]]; then
      echo "오늘 환불을 넣어요: ${namespace}-r1 30,000원 (결제 ${namespace}-p1, 주문일 2026-12-01)"
      psql < labs/session06/sql/late-refund.sql
      wait_bronze --table refunds --suffix r1
    else
      echo "결제를 취소로 정정해요: ${namespace}-p1 status success → cancelled (주문일 2026-12-01)"
      psql < labs/session06/sql/late-cancel.sql
      wait_bronze --table payments --suffix p1 --events 2
    fi
    refresh
    "${part1[@]}" diff "$namespace" --since "$before" ;;
esac
