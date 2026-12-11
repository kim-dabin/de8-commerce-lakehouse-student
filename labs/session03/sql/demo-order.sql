-- 3회차 demo.sh 1단계: 새 키의 주문과 결제를 한 트랜잭션으로 넣습니다.
-- 실행: demo.sh가 psql -v namespace=s03-... 로 실행합니다. 같은 키로 다시 실행하지 않습니다.
-- 주문 시각은 실행 시각이라 1회차 사례와 같은 날짜의 Gold 집계에 섞이지 않습니다.
BEGIN;
INSERT INTO orders (order_id, ordered_at, status)
VALUES (:'namespace' || '-o1', now(), 'confirmed');
INSERT INTO payments (payment_id, order_id, amount, status)
VALUES (:'namespace' || '-p1', :'namespace' || '-o1', 100000, 'success');
COMMIT;
