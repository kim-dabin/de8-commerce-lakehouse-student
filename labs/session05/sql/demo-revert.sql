-- 5회차 demo.sh 4단계: 잘못된 정정을 되돌립니다. 두 번째 환불을 원래 금액 10,000원으로 다시 정정합니다.
UPDATE refunds SET amount = 10000
WHERE refund_id = :'namespace' || '-r2';
