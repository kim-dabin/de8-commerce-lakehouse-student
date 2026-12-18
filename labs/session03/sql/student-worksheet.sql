-- 3회차 — Flink → Iceberg Bronze 적재: 설정 읽기·예측·commit 이력과 지연 조회용 파일입니다.
-- 강사가 실행하고 화면을 공유합니다. 결과는 Lakehouse Explorer(조회 전용 웹 화면)에서 SQL로 확인합니다.
-- 예측 칸은 [B]의 세 곳뿐입니다. 결과를 보기 전에 채우고, 화면의 실제 결과와 대조합니다.
-- 전체 파일을 실행하지 마세요. [D]만 Spark SQL이고, [A]·[B]·[C]·[E]는 주석입니다.
-- 조회에 쓰는 키는 1회차 시연 사례(s01-demo-c·u·d)와 오늘 demo.sh가 새로 만드는 s03- 키입니다.
-- 이름 / 학생 ID:

-- ============================================================
-- [A] 설정 읽기 — 저장소 파일에서 찾을 값
-- ============================================================
-- 1. flink/ingest.sql.template의 kafka_events: 'format'='raw'라서 Kafka value 원문이 payload 한 컬럼에 들어옵니다.
-- 2. 같은 파일의 topic-pattern과 세 INSERT: Kafka를 한 번 읽어 topic 조건으로 Bronze 테이블 세 개에 나눠 씁니다.
-- 3. 같은 파일의 WHERE payload IS NOT NULL: value가 null인 tombstone만 빠지고 op=d 이벤트는 남습니다.
-- 4. compose.yaml의 CHECKPOINT_INTERVAL(기본 10s)이 같은 파일의 __CHECKPOINT_INTERVAL__ 자리에 들어갑니다.
--    checkpoint를 시작하는 간격이며 지연 상한이 아닙니다.
-- 5. 같은 파일의 'execution.checkpointing.mode'='EXACTLY_ONCE'와 'scan.startup.mode'='group-offsets'를 찾습니다.
-- 6. Bronze 테이블 속성 'flink.max-continuous-empty-commits'='360': 데이터가 없으면 checkpoint 360번(약 1시간)에 한 번만 빈 commit을 남깁니다.

-- ============================================================
-- [B] 예측 — 결과를 보기 전에 세 곳만 채웁니다
-- ============================================================
-- 예측 1. demo.sh가 환불 한 건을 넣었습니다. Flink가 이 행을 처리했지만 다음 checkpoint가 아직 끝나지 않았다면,
--         Explorer의 새 SELECT에 이 환불이 보일까요?
-- 답:
-- 예측 2. 다른 변경이 없는 동안 환불 한 건이 들어왔습니다. lake.bronze.refunds의 snapshot과 데이터 파일은 각각 몇 개 늘까요?
--         같은 checkpoint 간격 안에 환불 세 건이 들어왔다면 어떻게 달라질까요?
-- 답:
-- 예측 3. demo.sh로 한 번 잰 원천 → Bronze 지연이 7초였습니다. "이 파이프라인의 지연 목표는 7초"라고 말할 수 있을까요?
-- 답:

-- ============================================================
-- [C] Flink 상태 — REST 조회 (복습 때 각자 실행합니다)
-- ============================================================
-- ./labs/session03/lab.sh job               -- cdc-bronze 상태, checkpoint 설정·횟수, Iceberg sink 세 개
-- ./labs/session03/lab.sh checkpoints       -- 최근 checkpoint의 ID·시작 시각·완료 시각·소요 시간
-- ./labs/session03/lab.sh commits refunds   -- refunds 테이블의 최근 snapshot과 그 commit을 만든 checkpoint ID
-- 관찰 포인트: checkpoint ID는 10초마다 늘지만 snapshot은 데이터가 들어온 checkpoint에서만 생깁니다.

-- ============================================================
-- [D] Spark SQL — Bronze의 commit 이력과 지연 조회
-- ============================================================
-- Explorer의 SQL 탭에서 한 문장씩 실행합니다. 같은 조회가 `3회차 · …` 예제에 들어 있습니다.
-- <table>.snapshots·<table>.files·<table>.entries는 Iceberg 메타데이터 테이블이고, _file은 행이 들어 있는 데이터 파일 경로입니다.

-- D-1. refunds 테이블의 최근 commit입니다. (예측 2)
-- 관찰 포인트: 데이터 commit마다 added_data_files가 몇 개인지, checkpoint_id가 몇씩 건너뛰는지 봅니다.
SELECT committed_at, snapshot_id, parent_id, operation,
       summary['added-records'] AS added_records,
       summary['added-data-files'] AS added_data_files,
       summary['total-records'] AS total_records,
       summary['total-data-files'] AS total_data_files,
       summary['flink.max-committed-checkpoint-id'] AS checkpoint_id
FROM lake.bronze.refunds.snapshots
ORDER BY committed_at DESC
LIMIT 20;

-- D-2. 현재 데이터 파일 수와 파일당 행 수입니다. (예측 2)
-- 관찰 포인트: 행이 적은데 파일이 많으면 checkpoint마다 작은 파일이 생긴 것입니다(7회차 유지보수로 이어집니다).
SELECT count(*) AS data_files,
       sum(record_count) AS records,
       round(avg(record_count), 1) AS avg_records_per_file,
       round(avg(file_size_in_bytes)) AS avg_file_bytes
FROM lake.bronze.refunds.files;

-- D-3. 철회 사례의 행 → 데이터 파일 → 그 파일을 추가한 snapshot → checkpoint를 잇습니다.
-- 관찰 포인트: 세 이벤트가 서로 다른 파일·snapshot에 들어갔다면, 각 변경 사이에 checkpoint가 있었던 것입니다.
SELECT b.kafka_offset,
       get_json_object(b.payload, '$.op') AS op,
       b._file AS data_file,
       e.snapshot_id,
       s.committed_at,
       s.summary['flink.max-committed-checkpoint-id'] AS checkpoint_id
FROM lake.bronze.refunds b
LEFT JOIN lake.bronze.refunds.entries e ON e.data_file.file_path = b._file AND e.status < 2
LEFT JOIN lake.bronze.refunds.snapshots s ON s.snapshot_id = e.snapshot_id
WHERE coalesce(get_json_object(b.payload, '$.after.refund_id'),
               get_json_object(b.payload, '$.before.refund_id')) = 's01-demo-d-r1'
ORDER BY b.kafka_offset;

-- D-4. Flink가 행을 쓴 시각(ingested_at)과 그 행이 commit된 시각입니다. (예측 1)
-- 관찰 포인트: written_but_not_visible_ms 동안은 행이 파일에 쓰였어도 SELECT에 보이지 않았습니다.
SELECT coalesce(get_json_object(b.payload, '$.after.refund_id'),
                get_json_object(b.payload, '$.before.refund_id')) AS refund_id,
       get_json_object(b.payload, '$.op') AS op,
       b.ingested_at,
       s.committed_at,
       unix_millis(s.committed_at) - unix_millis(b.ingested_at) AS written_but_not_visible_ms
FROM lake.bronze.refunds b
LEFT JOIN lake.bronze.refunds.entries e ON e.data_file.file_path = b._file AND e.status < 2
LEFT JOIN lake.bronze.refunds.snapshots s ON s.snapshot_id = e.snapshot_id
WHERE coalesce(get_json_object(b.payload, '$.after.refund_id'),
               get_json_object(b.payload, '$.before.refund_id')) LIKE 's03-%'
ORDER BY b.ingested_at DESC
LIMIT 10;

-- D-5. 사례별 구간 지연입니다. 원천 커밋 → Debezium → Kafka → Flink → Iceberg commit. (예측 3)
-- 관찰 포인트: 대부분의 시간이 어느 구간에 있는지, 같은 조건에서 잰 값끼리도 얼마나 다른지 봅니다.
SELECT refund_id, kafka_offset, op,
       ts_ms - source_ts_ms AS source_to_debezium_ms,
       kafka_ms - ts_ms AS debezium_to_kafka_ms,
       ingested_ms - kafka_ms AS kafka_to_flink_ms,
       committed_ms - ingested_ms AS flink_to_commit_ms,
       committed_ms - source_ts_ms AS source_to_commit_ms
FROM (
  SELECT coalesce(get_json_object(b.payload, '$.after.refund_id'),
                  get_json_object(b.payload, '$.before.refund_id')) AS refund_id,
         b.kafka_offset,
         get_json_object(b.payload, '$.op') AS op,
         CAST(get_json_object(b.payload, '$.source.ts_ms') AS BIGINT) AS source_ts_ms,
         CAST(get_json_object(b.payload, '$.ts_ms') AS BIGINT) AS ts_ms,
         unix_millis(b.kafka_ts) AS kafka_ms,
         unix_millis(b.ingested_at) AS ingested_ms,
         unix_millis(s.committed_at) AS committed_ms
  FROM lake.bronze.refunds b
  LEFT JOIN lake.bronze.refunds.entries e ON e.data_file.file_path = b._file AND e.status < 2
  LEFT JOIN lake.bronze.refunds.snapshots s ON s.snapshot_id = e.snapshot_id
  WHERE coalesce(get_json_object(b.payload, '$.after.refund_id'),
                 get_json_object(b.payload, '$.before.refund_id')) LIKE 's01-demo-%'
) t
ORDER BY kafka_offset;
-- 같은 조회의 LIKE를 's03-%'로 바꾸면 demo.sh가 만든 새 사례를 봅니다.

-- ============================================================
-- [E] 진단 — 먼저 볼 구간 (README의 진단 표와 같습니다)
-- ============================================================
-- Kafka에는 있는데 Bronze에 없음      → ./labs/session03/lab.sh job으로 RUNNING 여부, ./labs/session03/lab.sh checkpoints로 최근 checkpoint가 COMPLETED인지,
--                                      D-1로 그 뒤 commit이 있었는지 봅니다. topic-pattern에 그 토픽이 들어 있는지도 봅니다.
-- checkpoint는 COMPLETED인데 snapshot이 없음 → 그 사이 새 데이터가 없었는지(빈 checkpoint) 먼저 봅니다.
-- 행 수에 비해 데이터 파일이 많음      → D-2의 파일당 행 수와 checkpoint 간격을 봅니다.
-- 사례 하나의 지연이 유난히 김         → D-5에서 어느 구간이 긴지 봅니다. checkpoint 실패·재시작이 있었는지 ./labs/session03/lab.sh checkpoints로 봅니다.

-- 관찰 메모는 선택이며, 수업 중에는 파일을 제출하지 않습니다.
-- 수업 후 복습 과제의 형식과 기한은 Discord 공지를 따릅니다.
-- 개인 도메인·원천 테이블 설계는 docs/project-template.md에 정리합니다. 공유 형식은 Discord 공지를 따릅니다.
