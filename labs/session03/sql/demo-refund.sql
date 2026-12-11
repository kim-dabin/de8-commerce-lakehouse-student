-- 3회차 demo.sh 2단계: 지연을 잴 변경 한 건입니다. 같은 키의 환불 20,000원을 넣습니다.
-- 실행: demo.sh가 psql -v namespace=s03-... 로 실행합니다. 같은 키로 다시 실행하지 않습니다.
INSERT INTO refunds (refund_id, payment_id, amount, status)
VALUES (:'namespace' || '-r1', :'namespace' || '-p1', 20000, 'success');
