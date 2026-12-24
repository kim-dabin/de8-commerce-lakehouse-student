-- 6회차 lab.sh <키> order: 지난 날짜 주문 한 건과 결제 100,000원을 한 트랜잭션으로 넣습니다.
-- 실행: lab.sh가 psql -v namespace=s06-... 로 실행합니다. 같은 키로 다시 실행하지 않습니다.
-- 주문 시각은 2026-12-01 03:00 UTC(한국 시각 12:00)로 고정합니다. 주문일(Asia/Seoul)은 2026-12-01입니다.
-- 1회차 사례(2026-10-01·10-19)와 4·5회차 demo.sh 주문(실행일)과 날짜가 겹치지 않습니다.
BEGIN;
INSERT INTO orders (order_id, ordered_at, status)
VALUES (:'namespace' || '-o1', TIMESTAMPTZ '2026-12-01 03:00:00+00', 'confirmed');
INSERT INTO payments (payment_id, order_id, amount, status)
VALUES (:'namespace' || '-p1', :'namespace' || '-o1', 100000, 'success');
COMMIT;
