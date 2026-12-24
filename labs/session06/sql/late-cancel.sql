-- 6회차 lab.sh <키> cancel: 지난 날짜 주문의 결제를 취소로 정정합니다. 같은 키의 p1 한 행만 바꿉니다.
-- Gold는 성공(success) 결제만 세고, 환불도 결제가 성공일 때만 셉니다. 그래서 paid와 refunded가 함께 빠집니다.
UPDATE payments SET status = 'cancelled'
WHERE payment_id = :'namespace' || '-p1';
