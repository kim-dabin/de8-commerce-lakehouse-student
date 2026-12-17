-- 5회차 demo.sh 3단계: 두 번째 환불을 90,000원으로 잘못 정정합니다. 환불 합 110,000원이 결제 100,000원보다 커집니다.
-- 원천의 CHECK(amount >= 0)는 통과합니다. 같은 키의 r2 한 행만 바꿉니다.
UPDATE refunds SET amount = 90000
WHERE refund_id = :'namespace' || '-r2';
