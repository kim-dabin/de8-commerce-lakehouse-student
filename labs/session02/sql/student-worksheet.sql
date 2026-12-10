-- 2회차 — PostgreSQL → Debezium → Kafka 수집: 설정 읽기·이벤트 예측·Bronze 원문 조회용 파일입니다.
-- 강사가 실행하고 화면을 공유합니다. 결과는 Lakehouse Explorer(조회 전용 웹 화면)에서 SQL로 확인합니다.
-- 학생은 결과를 보기 전에 예측 칸을 먼저 채우고, 화면의 실제 결과와 대조합니다.
-- 전체 파일을 실행하지 마세요. [B]는 PostgreSQL, [D]는 Spark SQL입니다. [A]·[C]·[E]는 주석으로 답합니다.
-- 조회에 쓰는 키는 1회차 시연 사례입니다: s01-demo-c(생성), s01-demo-u(생성 → 정정), s01-demo-d(생성 → 정정 → 철회).
-- 이름 / 학생 ID:

-- ============================================================
-- [A] 설정 읽기 — 저장소 파일에서 값을 찾아 주석으로 적습니다.
-- ============================================================
-- 1. compose.yaml의 source-db command에서 wal_level 값은 무엇인가요?
-- 답:
-- 2. sql/01-source.sql에서 publication 이름과 포함된 테이블은 무엇인가요?
-- 답:
-- 3. sql/01-source.sql에서 세 테이블의 REPLICA IDENTITY는 무엇으로 설정했나요?
-- 답:
-- 4. scripts/configure.py에서 slot.name, publication.name, plugin.name 값은 무엇인가요?
-- 답:
-- 5. topic.prefix가 cdc일 때 public.refunds의 토픽 이름은 무엇인가요?
-- 답:
-- 6. snapshot.mode와 tombstones.on.delete 값은 각각 무엇인가요?
-- 답:

-- ============================================================
-- [B] PostgreSQL — 원천 DB의 수집 조건 조회 (읽기 전용)
-- ============================================================
-- 원천 PostgreSQL(source-db)에만 실행하는 SELECT·SHOW입니다. Explorer에서는 실행할 수 없습니다.
-- publication·slot을 만들거나 지우지 않고, replica identity도 바꾸지 않습니다.

-- 예측: wal_level 값 =
SHOW wal_level;

-- 예측: 행 수 =        / 발행하는 변경 종류 =
SELECT pubname, puballtables, pubinsert, pubupdate, pubdelete, pubtruncate
FROM pg_publication
WHERE pubname = 'cdc_lab';

-- 예측: 행 수 =        / 테이블 이름 =
SELECT schemaname, tablename
FROM pg_publication_tables
WHERE pubname = 'cdc_lab'
ORDER BY schemaname, tablename;

-- relreplident: d = DEFAULT, f = FULL, i = INDEX, n = NOTHING
-- 예측: 세 테이블의 코드 =
SELECT c.relname AS table_name, c.relreplident AS replica_identity
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public'
  AND c.relname IN ('orders', 'payments', 'refunds')
ORDER BY c.relname;

-- 예측: slot_name =        / plugin =        / active =
SELECT slot_name, plugin, slot_type, database, active,
       restart_lsn, confirmed_flush_lsn, wal_status
FROM pg_replication_slots
WHERE slot_name = 'cdc_lab';

-- PostgreSQL은 LSN을 X/Y(16진수)로, Debezium의 source.lsn은 같은 위치를 10진수로 표기합니다.
SELECT pg_current_wal_lsn() AS current_lsn,
       pg_current_wal_lsn() - '0/0'::pg_lsn AS current_lsn_decimal;

-- TODO: 아래 질문에 한 줄씩 답하세요.
-- publication은 무엇을 정하나요?
-- replication slot은 무엇을 기억하나요? 소비자가 오래 멈추면 원천 DB에 무슨 일이 생기나요?
-- REPLICA IDENTITY FULL이 아니면 UPDATE·DELETE의 before에서 무엇이 달라지나요?
-- slot의 active = true는 Bronze 저장까지 끝났다는 뜻인가요?

-- ============================================================
-- [C] 이벤트 예측 — Kafka 메시지의 key와 value (주석으로 답합니다)
-- ============================================================
-- s01-demo-d 사례: 환불 s01-demo-d-r1을 20000으로 생성 → 30000으로 정정 → 철회(DELETE)했습니다.
-- 1. 세 변경의 value를 예측합니다.
-- INSERT: op =      / before =             / after.amount =
-- UPDATE: op =      / before.amount =      / after.amount =
-- DELETE: op =      / before.amount =      / after =
-- 2. 세 메시지의 Kafka key는 무엇인가요?
-- 답:
-- 3. DELETE 한 번에 Kafka에는 메시지가 몇 건 들어가나요? 각각의 value는 무엇인가요?
-- 답:
-- 4. 그중 Bronze에 저장되는 것은 몇 건인가요? 이유는 flink/ingest.sql.template의 어느 줄인가요?
-- 답:
-- 5. 환경을 처음 띄울 때 원천에 이미 있던 행은 O-001(orders), P-001(payments)뿐이었습니다.
--    op = r 이벤트는 토픽별로 몇 건일까요?  orders:      payments:      refunds:
-- 6. 주문 s01-demo-d-o1과 결제 s01-demo-d-p1은 한 트랜잭션(BEGIN … COMMIT)으로 INSERT했습니다.
--    두 이벤트에서 같을 값과 다를 값을 고릅니다.  source.txId:      source.lsn:      topic:      kafka_offset:
-- 7. source.ts_ms와 ts_ms는 각각 어느 시각인가요? 어느 쪽이 더 늦을까요?
-- 답:

-- ============================================================
-- [D] Spark SQL — Bronze에 남은 Kafka 원문 조회
-- ============================================================
-- Explorer의 SQL 탭에서 한 문장씩 실행합니다. 같은 조회가 `2회차 · …` 예제에 들어 있습니다.
-- 공통 Bronze는 토픽마다 테이블 하나입니다. payload가 Kafka value 원문이고,
-- topic·partition_id·kafka_offset이 그 메시지의 Kafka 위치입니다.

-- D-1. 아래 조회는 after.refund_id만 조건으로 씁니다.
-- 예측: 행 수 =        / 조회되는 op =
SELECT kafka_offset,
       get_json_object(payload, '$.op') AS op,
       get_json_object(payload, '$.before.amount') AS before_amount,
       get_json_object(payload, '$.after.amount') AS after_amount
FROM lake.bronze.refunds
WHERE get_json_object(payload, '$.after.refund_id') = 's01-demo-d-r1'
ORDER BY kafka_offset;
-- TODO: 삭제 이벤트도 조회되도록 WHERE 조건을 고친 SELECT를 아래에 씁니다.


-- D-2. 이벤트 원문에서 op·before/after·시각을 꺼냅니다.
-- 예측: 행 수 =        / op 순서 =        / d 행의 after_row =
SELECT kafka_offset,
       get_json_object(payload, '$.op') AS op,
       get_json_object(payload, '$.before') AS before_row,
       get_json_object(payload, '$.after') AS after_row,
       get_json_object(payload, '$.source.ts_ms') AS source_ts_ms,
       get_json_object(payload, '$.ts_ms') AS ts_ms
FROM lake.bronze.refunds
WHERE coalesce(get_json_object(payload, '$.after.refund_id'),
               get_json_object(payload, '$.before.refund_id')) = 's01-demo-d-r1'
ORDER BY kafka_offset;

-- D-3. 같은 이벤트의 수집 위치입니다.
-- 예측: partition_id =        / kafka_offset과 source_lsn은 행마다 커지나요? =
SELECT topic, partition_id, kafka_offset,
       get_json_object(payload, '$.op') AS op,
       get_json_object(payload, '$.source.lsn') AS source_lsn,
       get_json_object(payload, '$.source.txId') AS source_tx_id,
       kafka_ts, ingested_at
FROM lake.bronze.refunds
WHERE coalesce(get_json_object(payload, '$.after.refund_id'),
               get_json_object(payload, '$.before.refund_id')) = 's01-demo-d-r1'
ORDER BY kafka_offset;

-- D-4. 초기 snapshot으로 들어온 행입니다. 같은 조회를 payments·refunds 테이블에도 실행합니다.
-- 예측: orders 행 수 =        / payments 행 수 =        / refunds 행 수 =        / before_row =
-- source_snapshot은 snapshot 이벤트면 first·true·last 중 하나, 변경 이벤트(c·u·d)면 false입니다.
-- 예측: orders 행의 source_snapshot =        / payments 행의 source_snapshot =
SELECT topic, partition_id, kafka_offset,
       get_json_object(payload, '$.op') AS op,
       get_json_object(payload, '$.source.snapshot') AS source_snapshot,
       get_json_object(payload, '$.before') AS before_row,
       get_json_object(payload, '$.after') AS after_row
FROM lake.bronze.orders
WHERE get_json_object(payload, '$.op') = 'r'
ORDER BY kafka_offset;

-- D-5. 이벤트 한 건에서 PK와 금액을 읽는 자리입니다. event_parser.py와 같은 기준입니다.
-- 예측: 세 사례를 합한 행 수 =        / d 행의 pk_source =        / d 행의 event_amount =
SELECT kafka_offset,
       get_json_object(payload, '$.op') AS op,
       CASE WHEN get_json_object(payload, '$.op') = 'd' THEN 'before' ELSE 'after' END AS pk_source,
       coalesce(get_json_object(payload, '$.after.refund_id'),
                get_json_object(payload, '$.before.refund_id')) AS refund_id,
       CAST(CASE WHEN get_json_object(payload, '$.op') = 'd'
                 THEN get_json_object(payload, '$.before.amount')
                 ELSE get_json_object(payload, '$.after.amount') END AS BIGINT) AS event_amount
FROM lake.bronze.refunds
WHERE coalesce(get_json_object(payload, '$.after.refund_id'),
               get_json_object(payload, '$.before.refund_id')) LIKE 's01-demo-%'
ORDER BY kafka_offset;
-- 이 조회는 이벤트 한 건씩의 해석입니다. 키별 최신 상태를 만드는 것은 4회차 Silver의 일입니다.

-- D-6. 삭제 이벤트 바로 다음 offset이 Bronze에 있는지 봅니다.
-- 예측: s01-demo-d-r1 행의 next_offset_rows_in_bronze =        / 그 offset에 Kafka가 가진 메시지 =
SELECT get_json_object(d.payload, '$.before.refund_id') AS refund_id,
       d.kafka_offset AS delete_offset,
       d.kafka_offset + 1 AS next_offset,
       count(n.kafka_offset) AS next_offset_rows_in_bronze
FROM lake.bronze.refunds d
LEFT JOIN lake.bronze.refunds n
  ON n.partition_id = d.partition_id AND n.kafka_offset = d.kafka_offset + 1
WHERE get_json_object(d.payload, '$.op') = 'd'
GROUP BY get_json_object(d.payload, '$.before.refund_id'), d.kafka_offset
ORDER BY delete_offset;

-- ============================================================
-- [E] 진단 — 먼저 확인할 구간과 필요한 근거 (주석으로 답합니다)
-- ============================================================
-- 상황 1: 원천 UPDATE는 SELECT로 보이는데 Kafka 토픽에 그 키의 op = u가 없습니다.
-- 먼저 볼 구간 / 필요한 근거:
-- 상황 2: Kafka에는 op = u가 있는데 Bronze에는 없습니다.
-- 먼저 볼 구간 / 필요한 근거:
-- 상황 3: Bronze 조회에서 c와 u만 나옵니다. DELETE가 누락된 것일까요?
-- 먼저 볼 조회 조건 / 비교할 근거:
-- 상황 4: DELETE 뒤 Kafka 메시지는 4건인데 Bronze는 3행입니다. 한 건이 유실된 것일까요?
-- 답과 근거:
-- 상황 5: slot은 active = true이고 커넥터는 RUNNING입니다. 수집이 끝났다고 말할 수 있을까요?
-- 답과 근거:

-- 관찰 메모는 선택이며, 수업 중에는 파일을 제출하지 않습니다.
-- 수업 후 복습 과제의 형식과 기한은 Discord 공지를 따릅니다.
-- 오늘 개인 테이블 DDL·DML은 작성하지 않습니다. 개인 설계 확정은 3회차에 진행합니다.
