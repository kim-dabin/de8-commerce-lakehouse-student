#!/usr/bin/env bash
# Read-only inspections for the session 3 review.
# Flink is read with REST GET and Iceberg with SELECT; no DML, job, savepoint or table change.
set -euo pipefail
cd "$(dirname "$0")/../.."
usage='Usage: lab.sh job | checkpoints [--limit N] | commits [orders|payments|refunds] [--limit N]
       lab.sh s01-name-run|s03-name-run latency | wait [--table T] [--timeout S]'
first="${1:?$usage}"
shift
case "$first" in
  job|checkpoints|commits)
    exec ./scripts/lab.sh exec -T runner python labs/session03/commit_trace.py "$first" "$@" ;;
esac
namespace="$first"
if [[ ! "$namespace" =~ ^s0[13]-[a-z0-9-]{3,48}$ ]]; then
  echo "$usage" >&2; exit 2
fi
action="${1:?$usage}"
shift
case "$action" in
  latency|wait)
    exec ./scripts/lab.sh exec -T runner python labs/session03/commit_trace.py "$action" "$namespace" "$@" ;;
  *) echo "$usage" >&2; exit 2 ;;
esac
