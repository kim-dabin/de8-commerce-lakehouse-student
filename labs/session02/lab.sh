#!/usr/bin/env bash
# Read-only inspections for the session 2 review.
# No DML, connector change, offset commit, restart or reset.
set -euo pipefail
cd "$(dirname "$0")/../.."
usage='Usage: lab.sh source-config | connector | fixtures
       lab.sh s01-name-run source-rows|kafka|bronze|parse'
first="${1:?$usage}"
shift
case "$first" in
  source-config)
    exec ./scripts/lab.sh exec -T source-db psql -X -v ON_ERROR_STOP=1 -U source -d app \
      < labs/session02/sql/source-config.sql ;;
  connector)
    exec ./scripts/lab.sh exec -T runner python labs/session02/capture.py connector ;;
  fixtures)
    exec python3 labs/session02/event_parser.py "$@" ;;
esac
namespace="$first"
if [[ ! "$namespace" =~ ^s01-[a-z0-9-]{3,48}$ ]]; then
  echo "$usage" >&2; exit 2
fi
action="${1:?$usage}"
case "$action" in
  # Session 1 read-only actions for the same case key.
  source-rows|kafka|bronze)
    exec ./labs/session01/lab.sh "$namespace" "$action" ;;
  parse)
    exec ./scripts/lab.sh exec -T runner python labs/session02/capture.py parse "$namespace" ;;
  *) echo "$usage" >&2; exit 2 ;;
esac
