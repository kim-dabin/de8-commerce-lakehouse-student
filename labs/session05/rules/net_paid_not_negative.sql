-- 5회차 실습용 단일 테스트: 환불 합이 결제 합보다 커서 순결제액이 음수인 주문을 찾습니다.
-- dbt/tests에는 넣지 않았습니다. lab.sh rule이 임시 복사본 프로젝트에서만 이 파일로 dbt test를 실행합니다.
-- 결과가 0행이면 통과, 한 행이라도 나오면 실패입니다.
select order_id, paid, refunded, net_paid
from {{ ref('mart_order_settlement') }}
where net_paid < 0
