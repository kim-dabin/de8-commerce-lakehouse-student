#!/usr/bin/env bash
# 수업 전에 생성·정정·철회 세 사례를 준비해요. 기존 데이터는 그대로 둬요.
set -euo pipefail
cd "$(dirname "$0")/../.."

created=0
for namespace in s01-demo-c s01-demo-u s01-demo-d; do
  exists=$(./scripts/lab.sh exec -T source-db psql -X -U source -d app -Atc \
    "SELECT 1 FROM orders WHERE order_id = '${namespace}-o1'")
  if [[ "$exists" == "1" ]]; then
    echo "$namespace 사례는 이미 준비돼 있어요."
    continue
  fi

  echo "$namespace 사례를 준비해요."
  ./labs/session01/lab.sh "$namespace" payment
  ./labs/session01/lab.sh "$namespace" wait --event payment
  ./labs/session01/lab.sh "$namespace" refund
  ./labs/session01/lab.sh "$namespace" wait --event refund
  if [[ "$namespace" != "s01-demo-c" ]]; then
    ./labs/session01/lab.sh "$namespace" correction
    ./labs/session01/lab.sh "$namespace" wait --event correction
  fi
  if [[ "$namespace" == "s01-demo-d" ]]; then
    ./labs/session01/lab.sh "$namespace" delete
    ./labs/session01/lab.sh "$namespace" wait --event delete
  fi
  created=1
done

if [[ "$created" == "1" ]]; then
  ./labs/session01/lab.sh s01-demo-d refresh
fi

echo "Explorer 예제 '1회차 · …'에서 확인해요."
