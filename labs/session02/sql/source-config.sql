-- 2회차 복습용: 원천 PostgreSQL의 수집 조건을 읽기 전용으로 조회합니다.
-- 실행: ./labs/session02/lab.sh source-config
SET default_transaction_read_only = on;

\echo '== 1. WAL 설정 (compose.yaml의 source-db command)'
SELECT name, setting FROM pg_settings
WHERE name IN ('wal_level', 'max_replication_slots', 'max_wal_senders')
ORDER BY name;

\echo '== 2. publication: 어떤 변경 종류를 발행하는가'
SELECT pubname, puballtables, pubinsert, pubupdate, pubdelete, pubtruncate
FROM pg_publication;

\echo '== 3. publication에 들어 있는 테이블'
SELECT pubname, schemaname, tablename
FROM pg_publication_tables
ORDER BY pubname, schemaname, tablename;

\echo '== 4. replica identity: UPDATE·DELETE의 before에 무엇이 담기는가'
SELECT c.relname AS table_name,
       CASE c.relreplident WHEN 'd' THEN 'DEFAULT' WHEN 'f' THEN 'FULL'
                           WHEN 'i' THEN 'INDEX' WHEN 'n' THEN 'NOTHING' END AS replica_identity
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public' AND c.relname IN ('orders', 'payments', 'refunds')
ORDER BY c.relname;

\echo '== 5. replication slot: 소비자가 어디까지 확인했고 WAL을 얼마나 붙잡고 있는가'
SELECT slot_name, plugin, slot_type, database, active,
       restart_lsn, confirmed_flush_lsn, wal_status,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal
FROM pg_replication_slots;

\echo '== 6. 현재 WAL 위치: PostgreSQL 표기(X/Y)와 Debezium source.lsn의 10진수 표기'
SELECT pg_current_wal_lsn() AS current_lsn,
       pg_current_wal_lsn() - '0/0'::pg_lsn AS current_lsn_decimal;
