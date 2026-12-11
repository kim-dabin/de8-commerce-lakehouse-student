"""lab.sh stays read-only and demo.sh writes only new keys; checked from the files, no services."""
from pathlib import Path
import re
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[3]
LAB = ROOT / 'labs/session03'


def sql_statements(path):
    sql = re.sub(r'--[^\n]*', '', path.read_text())
    return [' '.join(s.split()) for s in sql.split(';') if s.strip()]


class LabTests(unittest.TestCase):
    def test_lab_sh_only_runs_the_read_only_tool(self):
        text = (LAB / 'lab.sh').read_text()
        self.assertEqual(re.findall(r'exec (\S+(?: \S+){3})', text),
                         ['./scripts/lab.sh exec -T runner'] * 2)
        self.assertEqual(set(re.findall(r'python (\S+)', text)), {'labs/session03/commit_trace.py'})
        for word in ('psql', 'INSERT', 'demo.sh', 'sql-client', 'flink_state', 'bootstrap', 'stop.sh', 'restart'):
            self.assertNotIn(word, text)

    def test_lab_sh_rejects_unknown_input_before_docker(self):
        for args in (['bad-namespace', 'latency'], ['s02-demo-d', 'latency'], ['s03-demo-1', 'insert'], ['s01-demo-d']):
            with self.subTest(args=args):
                run = subprocess.run([str(LAB / 'lab.sh'), *args], capture_output=True, text=True)
                self.assertEqual(run.returncode, 2 if len(args) == 2 else 1)
                self.assertIn('Usage: lab.sh', run.stderr)

    def test_commit_trace_uses_get_and_select_only(self):
        text = (LAB / 'commit_trace.py').read_text()
        self.assertNotRegex(text, r'requests\.(put|post|delete|patch)|KafkaProducer|psycopg2')
        self.assertNotRegex(text, r'(?i)\b(insert|update|merge|delete|create|drop|alter|truncate|refresh|call)\s+(into|table|from|lake)')
        self.assertNotRegex(text, r"/(stop|cancel|savepoints|rescaling|yarn-cancel)\b|'PATCH'")
        self.assertIn('requests.get(FLINK + path', text)

    def test_commit_trace_rejects_bad_arguments(self):
        for args in (['latency', "s03-x'1"], ['commits', 'cdc_events'], ['job', 'extra'], ['checkpoints', '--limit', '500']):
            with self.subTest(args=args):
                run = subprocess.run(['python3', str(LAB / 'commit_trace.py'), *args], capture_output=True, text=True)
                self.assertEqual(run.returncode, 2)


class DemoTests(unittest.TestCase):
    def test_demo_sql_only_inserts_rows_of_the_new_key(self):
        found = sql_statements(LAB / 'sql/demo-order.sql') + sql_statements(LAB / 'sql/demo-refund.sql')
        inserts = [s for s in found if s not in ('BEGIN', 'COMMIT')]
        self.assertEqual([re.match(r'INSERT INTO (\w+)', s)[1] for s in inserts], ['orders', 'payments', 'refunds'])
        for sql in inserts:
            with self.subTest(sql=sql[:30]):
                self.assertNotRegex(sql, r'(?i)\b(update|delete|truncate|drop|alter|on conflict)\b')
                self.assertNotIn("'s01-", sql)
                self.assertRegex(sql, r":'namespace' \|\| '-(o1|p1|r1)'")
        self.assertIn('now()', (LAB / 'sql/demo-order.sql').read_text())

    def test_demo_uses_a_fresh_s03_key_and_checks_it_first(self):
        text = (LAB / 'demo.sh').read_text()
        self.assertIn('s03-$(date -u +%Y%m%d-%H%M%S)', text)
        self.assertLess(text.index('exists=$('), text.index('demo-order.sql'))
        self.assertLess(text.index('demo-order.sql'), text.index('demo-refund.sql'))
        self.assertNotRegex(text, r'session01/(demo|lab)\.sh|flink_state|stop\.sh|bootstrap')

    def test_demo_rejects_bad_keys_before_docker(self):
        for args in (['s01-demo-d'], ["s03-x'1"], ['s03-ok', 'extra']):
            with self.subTest(args=args):
                run = subprocess.run([str(LAB / 'demo.sh'), *args], capture_output=True, text=True)
                self.assertEqual(run.returncode, 2)


if __name__ == '__main__':
    unittest.main()
