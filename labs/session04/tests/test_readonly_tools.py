"""lab.sh and silver_trace.py stay read-only and demo.sh writes only new keys; checked from the files, no services."""
from pathlib import Path
import re
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
LAB = ROOT / 'labs/session04'
from labs.session04.silver_trace import (PLAN_COLUMNS, SNAPSHOT_COLUMNS, check_sql, merge_action_sql, plan_sql,
                                         ranked_sql, render_check, render_plan, render_snapshots, render_versions,
                                         row_json_sql, silver_sql, snapshots_sql, table_arg, versions_sql)
from tools.explorer.app.sql_guard import validate_sql

PIPELINE = (ROOT / 'scripts/pipeline.py').read_text()


def sql_statements(path):
    sql = re.sub(r'--[^\n]*', '', path.read_text())
    return [' '.join(s.split()) for s in sql.split(';') if s.strip()]


def flat(sql):
    return ' '.join(sql.split())


class PipelineStepTests(unittest.TestCase):
    """The read-only tool must rank and decide exactly as scripts/pipeline.py refresh() does."""

    def test_version_order_matches_refresh(self):
        self.assertIn('ORDER BY source_lsn DESC, kafka_offset DESC) rn FROM typed', PIPELINE)
        self.assertIn('ORDER BY source_lsn DESC, kafka_offset DESC) AS version_rank', flat(ranked_sql('refunds', 'refund_id')))
        self.assertIn("COALESCE(CAST(get_json_object(payload,'$.source.lsn') AS BIGINT),-1) source_lsn", PIPELINE)
        self.assertIn("COALESCE(CAST(get_json_object(payload,'$.source.lsn') AS BIGINT),-1) AS source_lsn",
                      flat(ranked_sql('refunds', 'refund_id')))

    def test_delete_reads_before_like_refresh(self):
        self.assertIn("WHEN get_json_object(payload, '$.op')='d'", ' '.join(PIPELINE.split()).replace("CASE WHEN", "WHEN"))
        self.assertIn("get_json_object(payload,'$.op')='d' THEN get_json_object(payload,'$.before')", row_json_sql())

    def test_merge_condition_matches_refresh(self):
        self.assertIn('WHEN MATCHED AND (s.source_lsn > t.source_lsn OR (s.source_lsn=t.source_lsn AND s.kafka_offset>t.kafka_offset))',
                      PIPELINE)
        self.assertIn('WHEN NOT MATCHED THEN INSERT', PIPELINE)
        self.assertNotIn('WHEN MATCHED THEN DELETE', PIPELINE)
        self.assertIn('s.source_lsn > t.source_lsn OR (s.source_lsn = t.source_lsn AND s.kafka_offset > t.kafka_offset)',
                      merge_action_sql())
        self.assertIn("WHERE rn=1 AND {pk_present}", PIPELINE)
        self.assertIn('WHERE s.version_rank = 1 AND s.refund_id IS NOT NULL', flat(plan_sql('refunds', 'refund_id')))


class CompositeKeyTests(unittest.TestCase):
    """A tuple key in MODELS ranks, joins and counts on every key column, as refresh() does."""
    KEY = ('dataset_id', 'section_id')

    def test_refresh_builds_every_key_column_into_the_sql(self):
        self.assertIn('keys = [key] if isinstance(key, str) else list(key)', PIPELINE)
        self.assertIn('pk = ", ".join(keys)', PIPELINE)
        self.assertIn('pk_present = " AND ".join(f"{k} IS NOT NULL" for k in keys)', PIPELINE)
        self.assertIn('on = " AND ".join(f"t.{k}=s.{k}" for k in keys)', PIPELINE)

    def test_rank_partitions_on_both_columns(self):
        sql = flat(ranked_sql('sections', self.KEY))
        self.assertIn('PARTITION BY dataset_id, section_id ORDER BY source_lsn DESC, kafka_offset DESC', sql)
        self.assertIn("'$.dataset_id') AS dataset_id", sql)
        self.assertIn("'$.section_id') AS section_id", sql)

    def test_plan_joins_and_filters_on_both_columns(self):
        sql = flat(plan_sql('sections', self.KEY))
        self.assertIn('ON CAST(t.dataset_id AS STRING) = s.dataset_id AND CAST(t.section_id AS STRING) = s.section_id', sql)
        self.assertIn('WHERE s.version_rank = 1 AND s.dataset_id IS NOT NULL AND s.section_id IS NOT NULL', sql)
        self.assertIn("concat_ws(' | ', s.dataset_id, s.section_id) AS key", sql)
        self.assertEqual(tuple(re.findall(r'\bAS (\w+)', sql.split('FROM (')[0])), PLAN_COLUMNS)
        validate_sql(sql)

    def test_check_counts_distinct_column_pairs(self):
        self.assertIn('count(DISTINCT dataset_id, section_id) AS silver_keys', flat(check_sql('sections', self.KEY)))

    def test_single_key_sql_keeps_its_shape(self):
        self.assertIn('PARTITION BY refund_id ORDER BY', flat(ranked_sql('refunds', 'refund_id')))
        self.assertIn('count(DISTINCT refund_id) AS silver_keys', flat(check_sql('refunds', 'refund_id')))


class RenderTests(unittest.TestCase):
    """The default output is a short table; --json keeps every field."""

    def test_check_shows_one_line_per_table(self):
        data = {'tables': [{'table': 'sections', 'business_key': ['dataset_id', 'section_id'], 'silver_rows': 3,
                            'keys_with_more_than_one_row': 0, 'deleted_rows': 1, 'bronze_keys': 3,
                            'next_merge': {'insert': 0, 'update': 0, 'unchanged': 3}, 'in_step_with_bronze': True}]}
        lines = render_check(data)
        self.assertIn('dataset_id, section_id', lines[2])
        self.assertIn('0 / 0 / 3', lines[2])
        self.assertTrue(lines[-1].startswith('볼 곳:'))

    def test_check_names_a_missing_table(self):
        data = {'tables': [{'table': 'price_offers', 'business_key': 'offer_id', 'error': 'no Silver table yet'},
                           {'table': 'wishlists', 'business_key': 'wishlist_id', 'error': 'no Bronze table yet'}]}
        lines = render_check(data)
        self.assertRegex(lines[2], r'^price_offers +offer_id +Silver 테이블 없음')
        self.assertRegex(lines[3], r'^wishlists +wishlist_id +Bronze 테이블 없음')

    def test_plan_before_the_first_merge_reads_no_silver_table(self):
        sql = flat(plan_sql('price_offers', 'offer_id', silver_exists=False))
        self.assertNotIn('lake.silver', sql)
        self.assertIn('ON false', sql)
        validate_sql(sql)

    def test_plan_lists_keys_that_change(self):
        data = {'table': 'refunds', 'business_key': 'refund_id', 'bronze_keys': 2,
                'merge_actions': {'insert': 1, 'update': 0, 'unchanged': 1},
                'changes': [{'key': 's04-x-r1', 'op': 'u', 'source_lsn': 10, 'kafka_offset': 5, 'silver_lsn': None,
                             'silver_offset': None, 'merge_action': 'insert'}]}
        text = '\n'.join(render_plan(data))
        self.assertIn('insert 1 · update 0 · unchanged 1', text)
        self.assertRegex(text, r's04-x-r1 +u +10 +5 +- +- +insert')

    def test_versions_show_amount_not_the_whole_row(self):
        row = '{"refund_id":"s04-x-r1","payment_id":"s04-x-p1","amount":25000,"status":"requested"}'
        data = {'namespace': 's04-x', 'tables': [{'table': 'refunds', 'key': 's04-x-r1', 'silver_has_latest': True,
                'bronze_versions': [{'kafka_offset': 7, 'op': 'u', 'source_lsn': 99, 'version_rank': 1, 'row_json': row}],
                'silver_rows': [{'is_deleted': False, 'source_lsn': 99, 'kafka_offset': 7, 'row_json': row}]}]}
        text = '\n'.join(render_versions(data))
        self.assertIn('25000', text)
        self.assertNotIn('payment_id', text)
        self.assertIn('Silver가 순위 1 버전을 가짐: 예', text)

    def test_snapshots_keep_the_record_counts(self):
        data = {'table': 'lake.silver.refunds', 'snapshots': [{'committed_at': '2026-12-18 13:00:00.123', 'snapshot_id': 1,
                'operation': 'overwrite', 'added_records': '5', 'deleted_records': '5', 'total_records': '9',
                'added_data_files': '1', 'deleted_data_files': '1'}]}
        self.assertRegex(render_snapshots(data)[2], r'^2026-12-18 13:00:00 +overwrite +5 +5 +9 +1 +1$')


class TableArgTests(unittest.TestCase):
    def test_full_table_names_read_as_the_models_name(self):
        for name in ('payments', 'silver.payments', 'lake.silver.payments', 'lake.bronze.payments', 'bronze.payments'):
            with self.subTest(name=name):
                self.assertEqual(table_arg(name), 'payments')
        self.assertEqual(table_arg('lake.gold.payments'), 'lake.gold.payments')


class SqlTests(unittest.TestCase):
    def test_every_query_is_a_select_on_bronze_or_silver(self):
        queries = [ranked_sql('refunds', 'refund_id'), plan_sql('refunds', 'refund_id'), check_sql('refunds', 'refund_id'),
                   snapshots_sql('refunds', 3), versions_sql('refunds', 's04-demo-1'), silver_sql('refunds', 's04-demo-1')]
        for sql in queries:
            with self.subTest(sql=sql[:40]):
                validate_sql(flat(sql))
                for source in re.findall(r'\b(?:FROM|JOIN)\s+([\w.]+)', sql):
                    self.assertRegex(source, r'^lake\.(bronze|silver)\.refunds(\.snapshots)?$')

    def test_plan_and_snapshot_columns_follow_the_aliases(self):
        self.assertEqual(tuple(re.findall(r'\bAS (\w+)', plan_sql('refunds', 'refund_id').split('FROM (')[0])), PLAN_COLUMNS)
        self.assertEqual(tuple(re.findall(r'\bAS (\w+)', snapshots_sql('refunds', 3))), SNAPSHOT_COLUMNS[3:])

    def test_versions_use_the_session_key(self):
        sql = versions_sql('payments', 's04-demo-1')
        self.assertIn("'$.payment_id') = 's04-demo-1-p1'", sql)
        self.assertIn("payment_id = 's04-demo-1-p1'", silver_sql('payments', 's04-demo-1'))


class LabTests(unittest.TestCase):
    def test_lab_sh_only_runs_the_read_only_tool(self):
        text = (LAB / 'lab.sh').read_text()
        self.assertEqual(re.findall(r'exec (\S+(?: \S+){3})', text), ['./scripts/lab.sh exec -T runner'] * 2)
        self.assertEqual(set(re.findall(r'python (\S+)', text)), {'labs/session04/silver_trace.py'})
        for word in ('psql', 'INSERT', 'demo.sh', 'pipeline.py', 'silver-only', 'bootstrap', 'stop.sh', 'restart'):
            self.assertNotIn(word, text)

    def test_compose_wrapper_points_session_commands_to_the_lab_tool(self):
        for args in (['check'], ['plan', 'lake.silver.payments'], ['s04-demo-1', 'versions'], ['refresh']):
            with self.subTest(args=args):
                run = subprocess.run([str(ROOT / 'scripts/lab.sh'), *args], capture_output=True, text=True)
                self.assertEqual(run.returncode, 2)
                self.assertIn(f'Docker Compose 래퍼라서 {args[0]} 같은 회차 실습 명령을 받지 않습니다.', run.stderr)
                self.assertIn('./labs/session04/lab.sh check', run.stderr)

    def test_lab_sh_rejects_unknown_input_before_docker(self):
        for args in (['bad-namespace', 'versions'], ['s02-demo-d', 'versions'], ['s04-demo-1', 'merge'], ['s04-demo-1']):
            with self.subTest(args=args):
                run = subprocess.run([str(LAB / 'lab.sh'), *args], capture_output=True, text=True)
                self.assertEqual(run.returncode, 2 if len(args) == 2 else 1)
                self.assertIn('Usage: lab.sh', run.stderr)

    def test_silver_trace_runs_select_only(self):
        text = (LAB / 'silver_trace.py').read_text()
        self.assertNotRegex(text, r'requests\.|KafkaProducer|psycopg2|subprocess|import refresh|refresh\(cursor')
        self.assertNotRegex(text, r'(?i)\b(insert|update|merge|delete|create|drop|alter|truncate|call)\s+(into|table|from|lake)')
        self.assertIn('from scripts.pipeline import MODELS', text)
        self.assertIn('from scripts.pipeline import connect', text)

    def test_silver_trace_rejects_bad_arguments(self):
        for args in (['versions', "s04-x'1"], ['plan', 'lake.gold.x'], ['check', 'refunds'], ['snapshots', '--limit', '500'],
                     ['wait', 's04-demo-1', '--events', '0']):
            with self.subTest(args=args):
                run = subprocess.run([sys.executable, str(LAB / 'silver_trace.py'), *args], capture_output=True, text=True)
                self.assertEqual(run.returncode, 2)


class DemoTests(unittest.TestCase):
    def test_demo_sql_changes_only_rows_of_the_new_key(self):
        found = [s for s in sql_statements(LAB / 'sql/demo-changes.sql') if s not in ('BEGIN', 'COMMIT')]
        self.assertEqual([re.match(r'(INSERT INTO|UPDATE) (\w+)', s).groups() for s in found],
                         [('INSERT INTO', 'orders'), ('INSERT INTO', 'payments'), ('INSERT INTO', 'refunds'),
                          ('UPDATE', 'refunds'), ('UPDATE', 'refunds')])
        for sql in found:
            with self.subTest(sql=sql[:30]):
                self.assertNotRegex(sql, r'(?i)\b(delete|truncate|drop|alter|on conflict)\b')
                self.assertNotIn("'s01-", sql)
                self.assertRegex(sql, r":'namespace' \|\| '-(o1|p1|r1)'")
        for sql in found[3:]:
            self.assertRegex(sql, r"WHERE refund_id = :'namespace' \|\| '-r1'$")
        self.assertEqual(re.findall(r'amount = (\d+)', ' '.join(found)), ['30000', '25000'])

    def test_demo_uses_a_fresh_s04_key_and_merges_twice(self):
        text = (LAB / 'demo.sh').read_text()
        self.assertIn('s04-$(date -u +%Y%m%d-%H%M%S)', text)
        self.assertLess(text.index('exists=$('), text.index('demo-changes.sql'))
        self.assertLess(text.index('demo-changes.sql'), text.index('--events 3'))
        self.assertLess(text.index('--events 3'), text.index('\nmerge\n'))
        self.assertEqual(text.count('\nmerge\n'), 2)
        self.assertIn('python scripts/pipeline.py --silver-only', text)
        self.assertNotRegex(text, r'session0[13]/(demo|lab)\.sh|flink_state|stop\.sh|bootstrap|dbt')

    def test_demo_rejects_bad_keys_before_docker(self):
        for args in (['s03-demo-d'], ["s04-x'1"], ['s04-ok', 'extra']):
            with self.subTest(args=args):
                run = subprocess.run([str(LAB / 'demo.sh'), *args], capture_output=True, text=True)
                self.assertEqual(run.returncode, 2)


if __name__ == '__main__':
    unittest.main()
