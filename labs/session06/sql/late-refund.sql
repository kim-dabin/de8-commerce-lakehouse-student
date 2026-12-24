-- 6회차 lab.sh <키> refund: 지난 날짜 주문의 결제에 환불 30,000원을 오늘 넣습니다.
-- Gold는 주문일 기준이라 이 환불은 오늘이 아니라 주문일(2026-12-01)의 일별 금액을 바꿉니다.
INSERT INTO refunds (refund_id, payment_id, amount, status)
VALUES (:'namespace' || '-r1', :'namespace' || '-p1', 30000, 'success');
