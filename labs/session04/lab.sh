#!/usr/bin/env bash
# Read-only inspections for the session 4 review.
# Bronze and Silver are read with SELECT; no DML, MERGE, Silver refresh or table change.
set -euo pipefail
cd "$(dirname "$0")/../.."
usage='Usage: lab.sh check | plan [table] [--limit N] | snapshots [table] [--limit N]   (add --json for every field)
       lab.sh s01-name-run|s03-name-run|s04-name-run versions | wait [--table T] [--events N] [--timeout S]'
first="${1:?$usage}"
shift
case "$first" in
  check|plan|snapshots)
    exec ./scripts/lab.sh exec -T runner python labs/session04/silver_trace.py "$first" "$@" ;;
esac
namespace="$first"
if [[ ! "$namespace" =~ ^s0[134]-[a-z0-9-]{3,48}$ ]]; then
  echo "$usage" >&2; exit 2
fi
action="${1:?$usage}"
shift
case "$action" in
  versions|wait)
    exec ./scripts/lab.sh exec -T runner python labs/session04/silver_trace.py "$action" "$namespace" "$@" ;;
  *) echo "$usage" >&2; exit 2 ;;
esac
