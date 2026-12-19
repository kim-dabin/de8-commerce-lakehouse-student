-- 5회차 — dbt Gold: 코드 읽기·예측·Silver와 Gold 대조·테스트 규칙 조회용 파일입니다.
-- 강사가 실행하고 화면을 공유합니다. 결과는 Lakehouse Explorer(조회 전용 웹 화면)에서 SQL로 확인합니다.
-- 예측 칸은 [B]의 세 곳뿐입니다. 결과를 보기 전에 채우고, 화면의 실제 결과와 대조합니다.
-- 전체 파일을 실행하지 마세요. [D]만 Spark SQL이고, [A]·[B]·[C]·[E]는 주석입니다.
-- 조회에 쓰는 키는 1회차 시연 사례(s01-demo-c·u·d)와 오늘 ./labs/session05/demo.sh가 새로 만드는 s05- 키입니다.
-- 이름 / 학생 ID:

-- ============================================================
-- [A] 코드 읽기 — 저장소 dbt/ 폴더에서 찾을 값
-- ============================================================
-- 1. dbt/dbt_project.yml: 모든 모델이 +materialized: table, +file_format: iceberg입니다.
--    models/silver/는 +schema: silver, models/gold/는 +schema: gold입니다.
-- 2. dbt/macros/generate_schema_name.sql: 지정한 스키마 이름을 그대로 씁니다(gold_silver가 아니라 silver).
-- 3. dbt/profiles.yml: Spark Thrift Server(host spark, port 10000)에 붙습니다. 계산과 Iceberg 쓰기는 Spark가 합니다.
-- 4. dbt/models/sources.yml: source('silver', ...) 세 개는 scripts/pipeline.py가 만든 Silver 현재 상태입니다. dbt가 만들지 않습니다.
-- 5. dbt/models/silver/*.sql: dim_order·fct_payment·fct_refund는 where not is_deleted로 삭제된 행을 뺍니다.
--    dim_order가 주문일(order_date)을 Asia/Seoul 기준으로 한 번 정합니다.
-- 6. dbt/models/gold/mart_order_settlement.sql: 결제·환불을 주문 단위로 먼저 합친 뒤 dim_order에 붙입니다.
--    paid = 성공 결제 합, refunded = 성공 환불 합(결제도 성공), net_paid = paid - refunded. 회계 매출이 아닙니다.
-- 7. dbt/models/gold/mart_daily_settlement.sql: ref('mart_order_settlement')를 주문일로 묶습니다.
-- 8. dbt/models/*/_*__models.yml의 tests:와 dbt/tests/settlement_balance.sql: 스키마 테스트 14개와 단일 테스트 1개입니다.

-- ============================================================
-- [B] 예측 — 결과를 보기 전에 세 곳만 채웁니다
-- ============================================================
-- 예측 1. 새 주문 한 건이 Bronze에 들어왔고 Silver 갱신(4회차 MERGE)까지 끝났습니다. dbt는 아직 실행하지 않았습니다.
--         Gold mart_order_settlement에 이 주문이 보일까요?
-- 답:
-- 예측 2. 결제 1건 100,000원에 부분 환불 2건(20,000원·10,000원)이 붙은 주문입니다.
--         주문·결제·환불을 먼저 조인한 뒤 결제 금액을 더하면 paid는 얼마가 나올까요?
-- 답:
-- 예측 3. 두 번째 환불을 90,000원으로 잘못 정정해 환불 합(110,000원)이 결제(100,000원)보다 커졌습니다.
--         Silver 갱신 뒤 dbt build를 하면 테스트가 실패할까요? Gold의 net_paid는 얼마일까요?
-- 답:

-- ============================================================
-- [C] dbt와 조회 도구 — 복습 때 각자 실행합니다
-- ============================================================
-- ./labs/session05/lab.sh dag                            -- dbt가 아는 source·모델·테스트 목록
-- ./labs/session05/lab.sh compiled mart_order_settlement  -- ref·source가 실제 테이블 이름으로 바뀐 SQL
-- ./labs/session05/lab.sh test                           -- 테스트 15개만 다시 실행(모델은 다시 만들지 않음)
-- ./labs/session05/lab.sh s01-demo-d trace                -- 한 주문의 Silver 현재 상태·Silver core·Gold를 나란히
-- ./labs/session05/lab.sh check                          -- 모든 주문의 Gold를 Silver 현재 상태로 다시 계산해 대조
-- ./labs/session05/lab.sh freshness                      -- 층별 마지막 commit 시각
-- ./labs/session05/lab.sh rule                           -- dbt/tests에 없는 규칙(순결제액 0 이상)을 임시로 더해 테스트
-- 관찰 포인트: 테스트는 정의한 규칙만 검사합니다. 통과는 "그 규칙을 어긴 행이 0행"이라는 뜻입니다.

-- ============================================================
-- [D] Spark SQL — Silver와 Gold 대조
-- ============================================================
-- Explorer의 SQL 탭에서 한 문장씩 실행합니다. 같은 조회가 `5회차 · …` 예제에 들어 있습니다.

-- D-1. 1회차 세 사례가 층마다 어떻게 보이는지입니다.
-- 관찰 포인트: 철회 사례는 Silver 현재 상태에 is_deleted = true로 남고, Silver core(fct_refund)에는 없고, Gold refunded는 0입니다.
SELECT r.refund_id, r.amount AS silver_amount, r.is_deleted AS silver_is_deleted,
       f.amount AS core_amount,
       g.order_id, g.paid, g.refunded, g.net_paid
FROM lake.silver.refunds r
LEFT JOIN lake.silver.fct_refund f ON f.refund_id = r.refund_id
LEFT JOIN lake.silver.payments p ON p.payment_id = r.payment_id
LEFT JOIN lake.gold.mart_order_settlement g ON g.order_id = p.order_id
WHERE r.refund_id LIKE 's01-demo-%'
ORDER BY r.refund_id;

-- D-2. 층별 마지막 commit 시각입니다. (예측 1)
-- 관찰 포인트: Gold의 시각은 마지막 dbt 실행 시각입니다. Silver보다 이르면 그 뒤의 변경은 Gold에 아직 없습니다.
SELECT 'silver.orders' AS table_name, max(committed_at) AS last_commit FROM lake.silver.orders.snapshots
UNION ALL SELECT 'silver.dim_order', max(committed_at) FROM lake.silver.dim_order.snapshots
UNION ALL SELECT 'gold.mart_order_settlement', max(committed_at) FROM lake.gold.mart_order_settlement.snapshots;

-- D-3. Gold를 Silver 현재 상태로 다시 계산해 대조합니다. (예측 1)
-- 관찰 포인트: dbt 모델과 같은 규칙(삭제 제외, success만, 환불은 성공 결제에 붙은 것만)입니다. 'Gold에 없음'은 dbt가 그 뒤 실행되지 않았다는 뜻입니다.
WITH o AS (SELECT order_id FROM lake.silver.orders WHERE NOT is_deleted),
p AS (SELECT payment_id, order_id, amount FROM lake.silver.payments WHERE NOT is_deleted AND status = 'success'),
paid AS (SELECT order_id, sum(amount) AS paid FROM p GROUP BY order_id),
refunded AS (SELECT p.order_id, sum(r.amount) AS refunded
             FROM lake.silver.refunds r JOIN p ON p.payment_id = r.payment_id
             WHERE NOT r.is_deleted AND r.status = 'success' GROUP BY p.order_id),
e AS (SELECT o.order_id, coalesce(paid.paid, 0) AS paid, coalesce(refunded.refunded, 0) AS refunded
      FROM o LEFT JOIN paid ON paid.order_id = o.order_id LEFT JOIN refunded ON refunded.order_id = o.order_id)
SELECT coalesce(e.order_id, g.order_id) AS order_id,
       e.paid - e.refunded AS expected_net_paid, g.net_paid AS gold_net_paid,
       CASE WHEN g.order_id IS NULL THEN 'Gold에 없음' WHEN e.order_id IS NULL THEN 'Silver에 없음'
            WHEN e.paid - e.refunded = g.net_paid THEN '같음' ELSE '다름' END AS result
FROM e FULL OUTER JOIN lake.gold.mart_order_settlement g ON g.order_id = e.order_id
ORDER BY result = '같음', order_id;

-- D-4. 결제와 환불을 먼저 조인하고 더하면 어떻게 되는지입니다. (예측 2)
-- 관찰 포인트: 환불이 두 건인 주문은 결제 행이 두 번 붙어 joined_paid가 gold_paid의 두 배가 됩니다.
SELECT g.order_id, g.paid AS gold_paid, count(*) AS joined_rows, sum(p.amount) AS joined_paid
FROM lake.gold.mart_order_settlement g
JOIN lake.silver.fct_payment p ON p.order_id = g.order_id AND p.status = 'success'
LEFT JOIN lake.silver.fct_refund f ON f.payment_id = p.payment_id AND f.status = 'success'
GROUP BY g.order_id, g.paid
ORDER BY joined_rows DESC, g.order_id;

-- D-5. dbt 테스트 규칙을 SQL로 직접 조회합니다. 0행(0건)이면 그 테스트는 통과입니다. (예측 3)
-- 관찰 포인트: settlement_balance는 net_paid = paid - refunded와 음수 금액만 봅니다. 환불 합이 결제보다 큰 주문은 잡지 않습니다.
SELECT order_id, paid, refunded, net_paid
FROM lake.gold.mart_order_settlement
WHERE net_paid != paid - refunded OR paid < 0 OR refunded < 0;
-- 같은 조회의 WHERE를 net_paid < 0으로 바꾸면 ./labs/session05/lab.sh rule이 더하는 규칙(rules/net_paid_not_negative.sql)과 같습니다.

-- D-6. dbt 실행마다 Gold에 새 snapshot이 생기는지 봅니다.
-- 관찰 포인트: table 모델은 실행할 때마다 테이블 전체를 다시 만듭니다. total_records가 그 시점의 주문 수입니다.
SELECT committed_at, snapshot_id, parent_id, operation,
       summary['added-records'] AS added_records, summary['total-records'] AS total_records
FROM lake.gold.mart_order_settlement.snapshots
ORDER BY committed_at DESC
LIMIT 10;

-- ============================================================
-- [E] 진단 — Gold 숫자가 이상할 때 먼저 볼 곳 (README의 진단 표와 같습니다)
-- ============================================================
-- Gold에 새 주문이 없음                 → D-2로 Gold 마지막 commit이 Silver보다 이른지 봅니다. dbt가 그 뒤 실행되지 않았습니다.
-- Silver에도 없음                       → 4회차 Silver 갱신(scripts/pipeline.py)이나 그 앞의 Bronze를 먼저 봅니다.
-- Gold 금액이 Silver로 계산한 값과 다름 → D-3의 '다름' 행. Gold가 예전 Silver로 만들어졌거나, 규칙(모델 SQL)이 바뀌었습니다.
-- 금액이 정확히 몇 배로 부풂           → D-4처럼 집계 전에 1:N 조인을 했는지 봅니다.
-- dbt build에서 테스트 FAIL             → 출력의 테스트 이름과 실패 행 수를 읽고, 같은 규칙을 D-5처럼 SELECT로 조회해 행을 찾습니다.
-- 하류 모델이 SKIP                      → 상류 모델의 테스트가 실패해 하류 Gold가 이전 내용으로 남은 것입니다. 원인을 고친 뒤 다시 build합니다.
-- 테스트는 모두 PASS인데 값이 이상함   → 그 이상함을 막는 규칙이 아직 없습니다. 규칙을 단일 테스트로 더합니다.

-- 관찰 메모는 선택이며, 수업 중에는 파일을 제출하지 않습니다.
-- 수업 후 복습 과제의 형식과 기한은 Discord 공지를 따릅니다.
-- 내 도메인의 지표 정의와 Gold 모델 의존 관계는 docs/project-template.md에 정리합니다.
