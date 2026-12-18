-- 4회차 — Spark SQL Silver: 코드 읽기·예측·키별 최신 버전과 MERGE 결과 조회용 파일입니다.
-- 강사가 실행하고 화면을 공유합니다. 결과는 Lakehouse Explorer(조회 전용 웹 화면)에서 SQL로 확인합니다.
-- 예측 칸은 [B]의 세 곳뿐입니다. 결과를 보기 전에 채우고, 화면의 실제 결과와 대조합니다.
-- 전체 파일을 실행하지 마세요. [D]만 Spark SQL이고, [A]·[B]·[C]·[E]는 주석입니다.
-- 조회에 쓰는 키는 1회차 시연 사례(s01-demo-c·u·d)와 demo.sh가 새로 만드는 s04- 키입니다.
-- 이름 / 학생 ID:

-- ============================================================
-- [A] 코드 읽기 — scripts/pipeline.py의 refresh()에서 찾을 것
-- ============================================================
-- 1. MODELS: 테이블마다 (업무 키, 컬럼과 타입)을 적습니다. refresh()는 이 목록을 돌며 테이블마다 같은 SQL을 만듭니다.
-- 2. CREATE TABLE IF NOT EXISTS lake.silver.{table}: 업무 컬럼 뒤에 is_deleted, source_lsn, kafka_offset, source_ts_ms를 붙입니다.
-- 3. CASE WHEN get_json_object(payload, '$.op')='d' THEN ... '$.before' ELSE ... '$.after': 삭제는 before에서, 나머지는 after에서 값을 읽습니다.
-- 4. COALESCE(CAST(get_json_object(payload,'$.source.lsn') AS BIGINT),-1): LSN이 없으면 -1로 두어 가장 오래된 것으로 봅니다.
-- 5. row_number() OVER(PARTITION BY {pk} ORDER BY source_lsn DESC, kafka_offset DESC)와 WHERE rn=1:
--    Bronze 전체에서 키마다 한 버전만 남깁니다. LSN이 크면 최신, LSN이 같으면 offset이 큰 쪽입니다.
-- 6. MERGE INTO lake.silver.{table} t USING incoming_{table} s ON {on}   (키 하나면 t.order_id=s.order_id, 복합 키면 키마다 AND)
--    WHEN MATCHED AND (s.source_lsn > t.source_lsn OR (같은 LSN AND s.kafka_offset > t.kafka_offset)) THEN UPDATE
--    WHEN NOT MATCHED THEN INSERT. DELETE 분기는 없습니다. 삭제도 UPDATE로 is_deleted=true가 됩니다.
-- 7. refresh()가 도는 때: bootstrap.sh 마지막, labs/session01/lab.sh <키> refresh, pipeline.py --silver-only.
--    기본 환경에는 자동 주기 실행이 없습니다. 돌리기 전까지 Silver는 Bronze보다 뒤처져 있습니다.

-- ============================================================
-- [B] 예측 — 결과를 보기 전에 세 곳만 채웁니다
-- ============================================================
-- 예측 1. 철회 사례 s01-demo-d-r1은 Bronze에 생성(c) 20,000 → 정정(u) 30,000 → 철회(d) 세 행이 있습니다.
--         Silver refunds에는 이 키가 몇 행 있고, amount와 is_deleted는 무엇일까요?
-- 답:
-- 예측 2. 한 키에 offset 10(LSN 400, c, 20,000), 11(LSN 500, u, 30,000)이 들어온 뒤,
--         Debezium이 비정상 종료 뒤 다시 시작하며 LSN 400 이벤트를 offset 12로 한 번 더 보냈습니다.
--         offset이 가장 큰 행을 최신으로 고르면 amount는? LSN을 먼저 보고 고르면 amount는?
-- 답:
-- 예측 3. 새 변경이 없는 상태에서 Silver MERGE를 한 번 더 돌립니다. Silver의 행 수와 값은 바뀔까요?
--         lake.silver.refunds의 snapshot은 늘어날까요?
-- 답:

-- ============================================================
-- [C] 읽기 전용 도구 — 조회만 합니다 (복습 때 각자 실행합니다)
-- ============================================================
-- ./labs/session04/lab.sh check               -- 테이블마다 Silver 행 수, 키당 두 행 이상인 키 수, 다음 MERGE의 insert·update 수
-- ./labs/session04/lab.sh plan refunds        -- 다음 MERGE가 키마다 무엇을 할지(insert·update·unchanged). MERGE는 하지 않습니다
-- ./labs/session04/lab.sh s01-demo-d versions -- 한 키의 Bronze 버전과 순위(version_rank), Silver 행을 나란히
-- ./labs/session04/lab.sh snapshots refunds   -- Silver refunds의 최근 snapshot(MERGE commit)
-- 관찰 포인트: Silver는 pipeline.py가 돌 때만 바뀝니다. check의 next_merge가 0이 아니면 Silver가 뒤처져 있는 것입니다.

-- ============================================================
-- [D] Spark SQL — Bronze 이력에서 Silver 현재 상태까지
-- ============================================================
-- Explorer의 SQL 탭에서 한 문장씩 실행합니다. 같은 조회가 `4회차 · …` 예제에 들어 있습니다.
-- 아래 조회의 안쪽 SELECT는 refresh()의 incoming 뷰와 같은 규칙으로 키·LSN·삭제 여부를 읽습니다.

-- D-1. Bronze 이벤트 수와 키 수, Silver 행 수입니다.
-- 관찰 포인트: Bronze는 변경마다 한 행, Silver는 키마다 한 행입니다. 키 수와 Silver 행 수가 다르면 MERGE가 아직 반영하지 않은 키가 있습니다.
SELECT (SELECT count(*) FROM lake.bronze.refunds) AS bronze_events,
       (SELECT count(DISTINCT coalesce(get_json_object(payload, '$.after.refund_id'),
                                       get_json_object(payload, '$.before.refund_id')))
        FROM lake.bronze.refunds) AS bronze_keys,
       (SELECT count(*) FROM lake.silver.refunds) AS silver_rows,
       (SELECT count(*) FROM lake.silver.refunds WHERE is_deleted) AS silver_deleted_rows;

-- D-2. 철회 사례 한 키의 Bronze 버전 셋과 Silver 한 행입니다. (예측 1)
-- 관찰 포인트: version_rank 1인 Bronze 행의 LSN·offset·금액이 Silver 행과 같습니다. 삭제된 키도 행은 남습니다.
SELECT 'bronze' AS layer, kafka_offset, op, source_lsn, amount, is_deleted,
       row_number() OVER (ORDER BY source_lsn DESC, kafka_offset DESC) AS version_rank
FROM (
  SELECT kafka_offset, op, source_lsn,
         get_json_object(row_json, '$.refund_id') AS refund_id,
         CAST(get_json_object(row_json, '$.amount') AS BIGINT) AS amount,
         op = 'd' AS is_deleted
  FROM (
    SELECT kafka_offset, get_json_object(payload, '$.op') AS op,
           COALESCE(CAST(get_json_object(payload, '$.source.lsn') AS BIGINT), -1) AS source_lsn,
           CASE WHEN get_json_object(payload, '$.op') = 'd' THEN get_json_object(payload, '$.before')
                ELSE get_json_object(payload, '$.after') END AS row_json
    FROM lake.bronze.refunds WHERE topic = 'cdc.public.refunds'
  ) e
) v
WHERE refund_id = 's01-demo-d-r1'
UNION ALL
SELECT 'silver', kafka_offset, CAST(NULL AS STRING), source_lsn, amount, is_deleted, CAST(NULL AS INT)
FROM lake.silver.refunds WHERE refund_id = 's01-demo-d-r1'
ORDER BY layer, kafka_offset;

-- D-3. 모든 환불 키의 버전 순위입니다. version_rank 1만 MERGE 입력이 됩니다. (예측 2)
-- 관찰 포인트: 키마다 rank 1이 정확히 하나입니다. 순서는 LSN이 먼저이고, LSN이 같을 때만 offset을 봅니다.
SELECT refund_id, kafka_offset, op, source_lsn, amount,
       row_number() OVER (PARTITION BY refund_id ORDER BY source_lsn DESC, kafka_offset DESC) AS version_rank
FROM (
  SELECT kafka_offset, get_json_object(payload, '$.op') AS op,
         COALESCE(CAST(get_json_object(payload, '$.source.lsn') AS BIGINT), -1) AS source_lsn,
         coalesce(get_json_object(payload, '$.after.refund_id'), get_json_object(payload, '$.before.refund_id')) AS refund_id,
         CAST(coalesce(get_json_object(payload, '$.after.amount'), get_json_object(payload, '$.before.amount')) AS BIGINT) AS amount
  FROM lake.bronze.refunds WHERE topic = 'cdc.public.refunds'
) v
ORDER BY refund_id, version_rank;

-- D-4. 다음 MERGE가 키마다 할 일입니다. MERGE를 하지 않고 SELECT로만 계산합니다.
-- 관찰 포인트: Silver에 없는 키는 insert, 더 새로운 버전이 있으면 update, 나머지는 unchanged입니다. MERGE 직후 다시 실행하면 모두 unchanged입니다.
SELECT s.refund_id, s.op, s.source_lsn, s.kafka_offset,
       t.source_lsn AS silver_lsn, t.kafka_offset AS silver_offset,
       CASE WHEN t.refund_id IS NULL THEN 'insert'
            WHEN s.source_lsn > t.source_lsn OR (s.source_lsn = t.source_lsn AND s.kafka_offset > t.kafka_offset) THEN 'update'
            ELSE 'unchanged' END AS merge_action
FROM (
  SELECT *, row_number() OVER (PARTITION BY refund_id ORDER BY source_lsn DESC, kafka_offset DESC) AS rn
  FROM (
    SELECT kafka_offset, get_json_object(payload, '$.op') AS op,
           COALESCE(CAST(get_json_object(payload, '$.source.lsn') AS BIGINT), -1) AS source_lsn,
           coalesce(get_json_object(payload, '$.after.refund_id'), get_json_object(payload, '$.before.refund_id')) AS refund_id
    FROM lake.bronze.refunds WHERE topic = 'cdc.public.refunds'
  ) v
) s
LEFT JOIN lake.silver.refunds t ON t.refund_id = s.refund_id
WHERE s.rn = 1 AND s.refund_id IS NOT NULL
ORDER BY merge_action, s.refund_id;

-- D-5. Silver refunds의 MERGE commit 이력입니다. (예측 3)
-- 관찰 포인트: 바뀐 키가 없어도 MERGE가 파일을 다시 쓰면 overwrite snapshot이 하나 늘고 deleted_records = added_records입니다.
SELECT committed_at, snapshot_id, operation,
       summary['added-records'] AS added_records,
       summary['deleted-records'] AS deleted_records,
       summary['total-records'] AS total_records,
       summary['added-data-files'] AS added_data_files,
       summary['deleted-data-files'] AS deleted_data_files
FROM lake.silver.refunds.snapshots
ORDER BY committed_at DESC
LIMIT 10;

-- ============================================================
-- [E] 진단 — 먼저 볼 곳 (README의 진단 표와 같습니다)
-- ============================================================
-- Bronze에는 새 변경이 있는데 Silver에 없음   → pipeline.py가 그 뒤에 돌았는지 봅니다. D-4나 ./labs/session04/lab.sh check의 insert·update 수가 0보다 큽니다.
-- Silver에 같은 키가 두 행 이상               → ./labs/session04/lab.sh check의 '키당 2행↑' 칸. MERGE의 ON 조건과 업무 키(MODELS의 pk)를 봅니다.
-- Silver 값이 Bronze의 최신 버전과 다름      → D-2·D-3에서 그 키의 rank 1과 Silver의 source_lsn·kafka_offset을 비교합니다.
-- 삭제한 키가 Silver에서 사라짐               → 이 코드는 행을 지우지 않습니다. is_deleted가 true인지 봅니다. Gold에서 거르는 것은 5회차입니다.
-- 삭제 행의 업무 컬럼이 비어 있음             → 원천 테이블이 REPLICA IDENTITY FULL인지 봅니다(2회차). 아니면 before에 PK만 옵니다.
-- 새 변경 없이 MERGE했는데 snapshot이 늘어남   → 정상입니다. D-5에서 deleted_records = added_records이고 행 수와 값은 그대로인지 봅니다.

-- 관찰 메모는 선택이며, 수업 중에는 파일을 제출하지 않습니다.
-- 수업 후 복습 과제의 형식과 기한은 Discord 공지를 따릅니다.
-- 내 도메인 Silver는 README "내 도메인 Silver 만들기"와 examples/personal-domain/04-silver-models.py를 따릅니다.
