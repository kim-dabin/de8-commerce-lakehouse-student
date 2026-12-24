-- 6회차 — 소급 정정과 증분·재처리(1부), dbt 계약과 계보(2부): 코드 읽기·예측·대조용 파일입니다.
-- 강사가 실행하고 화면을 공유합니다. 결과는 Lakehouse Explorer(조회 전용 웹 화면)에서 SQL로 확인합니다.
-- 예측 칸은 [B]의 세 곳뿐입니다(1부 두 곳, 2부 한 곳). 결과를 보기 전에 채우고, 화면의 실제 결과와 대조합니다.
-- 전체 파일을 실행하지 마세요. [D]만 Spark SQL이고, [A]·[B]·[C]·[E]는 주석입니다.
-- 조회에 쓰는 키는 ./labs/session06/lab.sh가 만드는 s06- 키(예: s06-late-1)이고, 지난 날짜는 2026-12-01입니다.
-- 이름 / 학생 ID:

-- ============================================================
-- [A] 코드 읽기 — 저장소에서 찾을 값
-- ============================================================
-- 1부
-- 1. dbt/models/gold/mart_order_settlement.sql: Gold는 주문일(order_date) 기준입니다. 환불이 오늘 들어와도
--    그 환불이 붙은 주문의 주문일 줄에 더해집니다. 결제가 success가 아니면 paid에도, 그 결제의 환불도 refunded에도 넣지 않습니다.
-- 2. dbt/models/gold/mart_daily_settlement.sql: materialized table. dbt를 실행할 때마다 모든 날짜를 다시 계산합니다.
-- 3. labs/session06/models/daily_settlement_incremental.sql: 같은 계산을 materialized incremental로 만듭니다.
--    unique_key='order_date'로 MERGE하고, 두 번째 실행부터는 order_date >= current_date - lookback_days(기본 3)만 다시 계산합니다.
-- 4. labs/session06/sql/late-order.sql: 주문 시각을 2026-12-01 03:00 UTC(한국 시각 12:00)로 고정합니다.
-- 5. 증분 모델은 dbt/에 없습니다. lab.sh incremental이 임시 복사본에만 더해 실행하고, lake.session06에 씁니다.
-- 2부
-- 6. dbt/models/silver/_silver__models.yml: fct_payment는 contract: {enforced: true}이고 amount는 data_type bigint입니다.
-- 7. dbt/models/silver/fct_payment.sql: select payment_id, order_id, amount, status 한 줄이 계약과 맞아야 합니다.
-- 8. 모델 yml의 config.meta에는 role만 있고 오너가 없습니다. 오너·용어·열 단위 계보는 카탈로그(OpenMetadata)에 둡니다.

-- ============================================================
-- [B] 예측 — 결과를 보기 전에 세 곳만 채웁니다
-- ============================================================
-- 예측 1. (1부) 2026-12-01 주문(결제 100,000원)에 오늘(실습하는 날) 환불 30,000원이 들어왔고, Silver 갱신과 dbt build를 했습니다.
--         일별 Gold mart_daily_settlement에서 어느 날짜 줄의 어느 열이 얼마에서 얼마로 바뀔까요?
-- 답:
-- 예측 2. (1부) 환불이 들어온 뒤 다시 볼 기간 3일짜리 증분 모델을 실행했습니다.
--         증분 테이블의 2026-12-01 줄 net_paid는 얼마이고, 전체 계산(mart_daily_settlement)과 같을까요?
-- 답:
-- 예측 3. (2부) 임시 복사본에서 fct_payment.sql의 amount를 cast(amount as string)으로 바꾸고 dbt run을 합니다.
--         언제 실패하고, lake.silver.fct_payment 테이블(snapshot)은 어떻게 될까요?
-- 답:

-- ============================================================
-- [C] 실습 도구 — 복습 때 각자 저장소 폴더 맨 위에서 실행합니다
-- ============================================================
-- 1부
-- ./labs/session06/lab.sh incremental             -- 증분 테이블 처음 만들기(모든 날짜) 뒤 전체 계산과 대조
-- ./labs/session06/lab.sh s06-late-1 order        -- 2026-12-01 주문·결제 100,000원 넣기 → Silver 갱신 → dbt build
-- ./labs/session06/lab.sh s06-late-1 refund       -- 오늘 환불 30,000원 → 2026-12-01 일별 Gold 전후 비교
-- ./labs/session06/lab.sh incremental --lookback 40   -- 다시 볼 기간을 늘려 지난 날짜까지 다시 계산
-- ./labs/session06/lab.sh s06-late-1 cancel       -- 결제 취소 정정 → 전후 비교
-- ./labs/session06/lab.sh full-refresh            -- 증분 테이블을 처음부터 다시 만들기(증분의 되돌리기)
-- ./labs/session06/lab.sh s06-late-1 history      -- 그 날짜의 일별 Gold를 dbt 실행마다(보고했던 숫자)
-- 2부
-- ./labs/session06/lab.sh contract-break type     -- 임시 복사본에서 타입을 바꿔 계약 실패
-- ./labs/session06/lab.sh contract-break rename   -- 임시 복사본에서 열 이름을 바꿔 계약 실패
-- ./labs/session06/lab.sh contract-ok             -- 저장소 dbt/ 그대로 fct_payment build(계약 통과)
-- ./labs/session06/lab.sh lineage fct_payment     -- 상류·하류·계약 열·테스트
-- 관찰 포인트: 증분은 "다시 볼 기간" 밖의 정정을 모릅니다. 계약은 열 모양만 지키고 값은 테스트가 지킵니다.

-- ============================================================
-- [D] Spark SQL — Explorer의 SQL 탭에서 한 문장씩 실행합니다
-- ============================================================
-- 같은 조회가 `6회차 · 1부 · …`, `6회차 · 2부 · …` 예제에 들어 있습니다.

-- D-1. (1부) s06- 키의 주문일과 Gold 금액입니다.
-- 관찰 포인트: ordered_at은 2026-12-01 03:00(UTC)이고 order_date는 2026-12-01(서울)입니다. 실습하는 날이 아닙니다.
SELECT o.order_id, o.ordered_at, o.order_date, p.payment_id, p.status AS silver_status,
       g.paid, g.refunded, g.net_paid, g.mart_built_at
FROM lake.silver.dim_order o
LEFT JOIN lake.silver.payments p ON p.order_id = o.order_id
LEFT JOIN lake.gold.mart_order_settlement g ON g.order_id = o.order_id
WHERE o.order_id LIKE 's06-%'
ORDER BY o.order_id;

-- D-2. (1부, 예측 1) 2026-12-01 일별 Gold 줄과 그날 주문별 금액입니다.
-- 관찰 포인트: 일별 줄은 그날 주문 줄들의 합입니다. 환불이 오늘 들어와도 바뀌는 것은 이 날짜 줄입니다.
SELECT order_date, order_count, paid, refunded, net_paid, mart_built_at
FROM lake.gold.mart_daily_settlement
WHERE order_date = DATE'2026-12-01';

-- D-3. (1부) 일별 Gold의 snapshot 이력입니다. dbt build마다 하나씩 생깁니다.
-- 관찰 포인트: 지난 snapshot에는 그때 보고했던 숫자가 남아 있습니다. ./labs/session06/lab.sh s06-late-1 history가 이것을 날짜 줄로 보여 줍니다.
SELECT committed_at, snapshot_id, operation, summary['total-records'] AS total_records
FROM lake.gold.mart_daily_settlement.snapshots
ORDER BY committed_at DESC
LIMIT 10;

-- D-4. (1부, 예측 2) 증분 테이블과 전체 계산의 날짜별 대조입니다. ./labs/session06/lab.sh incremental을 한 번 실행한 뒤에만 됩니다.
-- 관찰 포인트: '다름'·'증분에 없음'인 날짜는 증분 테이블이 마지막으로 계산한 뒤 바뀐 날짜입니다. built_at이 오래된 줄입니다.
SELECT coalesce(i.order_date, f.order_date) AS order_date,
       CASE WHEN f.order_date IS NULL THEN '전체에 없음' WHEN i.order_date IS NULL THEN '증분에 없음'
            WHEN i.net_paid = f.net_paid AND i.paid = f.paid AND i.refunded = f.refunded
                 AND i.order_count = f.order_count THEN '같음' ELSE '다름' END AS result,
       i.net_paid AS incremental_net_paid, f.net_paid AS full_net_paid, i.built_at AS incremental_built_at
FROM lake.session06.daily_settlement_incremental i
FULL OUTER JOIN lake.gold.mart_daily_settlement f ON f.order_date = i.order_date
ORDER BY result = '같음', order_date;

-- D-5. (1부) 증분 테이블의 snapshot 이력입니다.
-- 관찰 포인트: 증분 실행(MERGE)은 이전 snapshot 뒤에 이어 붙고, full-refresh는 테이블을 지우고 다시 만들어 이력이 다시 시작합니다.
SELECT committed_at, snapshot_id, parent_id, operation,
       summary['added-records'] AS added_records, summary['deleted-records'] AS deleted_records,
       summary['total-records'] AS total_records
FROM lake.session06.daily_settlement_incremental.snapshots
ORDER BY committed_at DESC
LIMIT 10;

-- D-6. (2부, 예측 3) fct_payment의 snapshot입니다. 계약 실패 전후에 실행합니다.
-- 관찰 포인트: contract-break 뒤에는 snapshot이 늘지 않고, contract-ok 뒤에는 하나 늘어납니다.
SELECT committed_at, snapshot_id, operation, summary['total-records'] AS total_records
FROM lake.silver.fct_payment.snapshots
ORDER BY committed_at DESC
LIMIT 5;

-- D-7. (2부) 계보를 데이터로 따라갑니다. 결제 한 건 → Silver core → 주문 Gold → 일별 Gold입니다.
-- 관찰 포인트: ./labs/session06/lab.sh lineage fct_payment의 하류 목록(fct_refund, mart_order_settlement, mart_daily_settlement)과 같은 길입니다.
SELECT p.payment_id, p.amount AS silver_amount, p.status AS silver_status, f.amount AS core_amount,
       g.order_id, g.order_date, g.paid AS order_paid, d.paid AS daily_paid, d.order_count AS daily_order_count
FROM lake.silver.payments p
LEFT JOIN lake.silver.fct_payment f ON f.payment_id = p.payment_id
LEFT JOIN lake.gold.mart_order_settlement g ON g.order_id = p.order_id
LEFT JOIN lake.gold.mart_daily_settlement d ON d.order_date = g.order_date
WHERE p.payment_id LIKE 's06-%'
ORDER BY p.payment_id;

-- ============================================================
-- [E] 진단 — 숫자가 이상할 때 먼저 볼 곳 (README의 진단 표와 같습니다)
-- ============================================================
-- 지난 날짜 숫자가 바뀜                 → D-1로 그 날짜의 주문을 찾고 D-3·history로 언제부터 바뀌었는지 봅니다. 정정이 들어온 날이 아니라 주문일 줄이 바뀝니다.
-- 증분 테이블만 전체 계산과 다름       → D-4의 '다름' 날짜와 days_ago. 다시 볼 기간보다 오래된 날짜입니다. --lookback을 늘리거나 full-refresh합니다.
-- 증분 테이블에 날짜가 없음            → 그 날짜의 주문이 마지막 증분 실행 뒤에 늦게 들어왔습니다. 위와 같습니다.
-- 증분 테이블에만 날짜가 남음          → 그 날짜의 주문이 모두 빠졌는데 MERGE는 지우지 않았습니다. full-refresh합니다.
-- dbt run이 "enforced contract" 오류  → 표의 mismatch_reason. 모델 SQL과 yml 계약 중 어느 쪽이 의도한 변경인지 정하고, 하류와 합의한 뒤 둘을 함께 고칩니다.
-- 계약은 통과하는데 값이 이상함        → 계약은 열 이름·타입만 봅니다. 값 규칙은 dbt 테스트(5회차)로 더합니다.

-- 관찰 메모는 선택이며, 수업 중에는 파일을 제출하지 않습니다.
-- 수업 후 복습 과제의 형식과 기한은 Discord 공지를 따릅니다.
-- 내 도메인의 소급 정정 사례와 다시 볼 기간은 docs/project-template.md에 정리합니다.
