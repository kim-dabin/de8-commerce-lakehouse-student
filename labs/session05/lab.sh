#!/usr/bin/env bash
# Read-only inspections for the session 5 review.
# Silver and Gold are read with SELECT; dbt only lists, compiles and tests. Nothing rebuilds a model or changes rows.
set -euo pipefail
cd "$(dirname "$0")/../.."
usage='Usage: lab.sh dag | compiled MODEL | test | rule | check | freshness
       lab.sh s01-name-run|s05-name-run trace | wait [--table T] [--suffix r1] [--events N]'
first="${1:?$usage}"
shift
dbt_args=(--project-dir dbt --profiles-dir dbt)
case "$first" in
  dag)
    [[ $# -eq 0 ]] || { echo "$usage" >&2; exit 2; }
    exec ./scripts/lab.sh exec -T runner dbt ls "${dbt_args[@]}" ;;
  compiled)
    model="${1:-}"
    if [[ $# -ne 1 || ! "$model" =~ ^(dim_order|fct_payment|fct_refund|mart_order_settlement|mart_daily_settlement)$ ]]; then
      echo 'Use one model: dim_order fct_payment fct_refund mart_order_settlement mart_daily_settlement' >&2; exit 2
    fi
    exec ./scripts/lab.sh exec -T runner dbt compile "${dbt_args[@]}" --select "$model" ;;
  test)
    [[ $# -eq 0 ]] || { echo "$usage" >&2; exit 2; }
    exec ./scripts/lab.sh exec -T runner dbt test "${dbt_args[@]}" ;;
  rule|check|freshness)
    [[ $# -eq 0 ]] || { echo "$usage" >&2; exit 2; }
    exec ./scripts/lab.sh exec -T runner python labs/session05/gold_trace.py "$first" ;;
esac
namespace="$first"
if [[ ! "$namespace" =~ ^s0[135]-[a-z0-9-]{3,48}$ ]]; then
  echo "$usage" >&2; exit 2
fi
action="${1:?$usage}"
shift
case "$action" in
  trace|wait)
    exec ./scripts/lab.sh exec -T runner python labs/session05/gold_trace.py "$action" "$namespace" "$@" ;;
  *) echo "$usage" >&2; exit 2 ;;
esac
