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
                                         ranked_sql, row_json_sql, silver_sql, snapshots_sql, versions_sql)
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
        self.assertIn("WHERE rn=1 AND {pk} IS NOT NULL", PIPELINE)
        self.assertIn('WHERE s.version_rank = 1 AND s.key IS NOT NULL', flat(plan_sql('refunds', 'refund_id')))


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
        for args in (['versions', "s04-x'1"], ['plan', 'lake.silver.x'], ['check', 'refunds'], ['snapshots', '--limit', '500'],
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
