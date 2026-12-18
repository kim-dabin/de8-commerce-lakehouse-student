"""lab.sh stays read-only and demo.sh writes only new keys; checked from the files, no services."""
from pathlib import Path
import re
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[3]
LAB = ROOT / 'labs/session05'


def sql_statements(path):
    sql = re.sub(r'--[^\n]*', '', path.read_text())
    return [' '.join(s.split()) for s in sql.split(';') if s.strip()]


class LabTests(unittest.TestCase):
    def test_lab_sh_runs_dbt_read_commands_and_the_read_only_tool(self):
        text = (LAB / 'lab.sh').read_text()
        self.assertEqual(set(re.findall(r'runner dbt (\w+)', text)), {'compile', 'test'})
        self.assertEqual(set(re.findall(r'python ([\w/.]+)', text)), {'labs/session05/gold_trace.py'})
        self.assertNotRegex(text, r'dbt (run|build|seed|snapshot)|--store-failures|--full-refresh')
        for word in ('psql', 'INSERT', 'UPDATE', 'demo.sh', 'pipeline.py', 'bootstrap', 'stop.sh', 'restart'):
            self.assertNotIn(word, text)

    def test_lab_sh_rejects_unknown_input_before_docker(self):
        cases = (['bad-namespace', 'trace'], ['s02-demo-d', 'trace'], ['s05-demo-1', 'build'],
                 ['compiled', 'orders'], ['compiled'], ['test', 'extra'], ['dag', 'extra'], ['rule', 'x'])
        for args in cases:
            with self.subTest(args=args):
                run = subprocess.run([str(LAB / 'lab.sh'), *args], capture_output=True, text=True)
                self.assertEqual(run.returncode, 2)
                self.assertTrue(run.stderr)

    def test_lab_sh_mistakes_show_the_command_to_type(self):
        # Mistakes seen in class: order reversed, a row key, a full table name, an unknown model.
        cases = {('trace', 's01-demo-d'): './labs/session05/lab.sh s01-demo-d trace',
                 ('s01-demo-d-o1', 'trace'): './labs/session05/lab.sh s01-demo-d trace',
                 ('lake.gold.mart_order_settlement',): '테이블 이름이 아니에요',
                 ('compiled', 'lake.silver.payments'): './labs/session05/lab.sh compiled mart_order_settlement',
                 ('s01-demo-d',): './labs/session05/lab.sh s01-demo-d trace',
                 ('check', '--limit', '3'): '--json만',
                 (): './labs/session05/lab.sh dag'}
        for args, hint in cases.items():
            with self.subTest(args=args):
                run = subprocess.run([str(LAB / 'lab.sh'), *args], capture_output=True, text=True)
                self.assertEqual(run.returncode, 2)
                self.assertIn(hint, run.stderr)

    def test_scripts_lab_sh_points_lab_commands_to_the_session_tools(self):
        # ./lab.sh check typed inside scripts/ reaches the compose wrapper; it must not run docker compose.
        for args in (['check'], ['plan', 'lake.silver.payments'], ['dag'], ['s05-run-1', 'trace'], ['freshness']):
            with self.subTest(args=args):
                run = subprocess.run(['./lab.sh', *args], cwd=ROOT / 'scripts', capture_output=True, text=True)
                self.assertEqual(run.returncode, 2)
                self.assertIn('./labs/session05/lab.sh check', run.stderr)
                self.assertIn('Docker Compose 래퍼', run.stderr)

    def test_gold_trace_selects_and_tests_only(self):
        text = (LAB / 'gold_trace.py').read_text()
        self.assertNotRegex(text, r'requests\.|KafkaProducer|psycopg2')
        self.assertNotRegex(text, r'(?i)\b(insert|update|merge|delete|create|drop|alter|truncate|refresh|call)\s+(into|table|from|lake)')
        self.assertEqual(re.findall(r"\['dbt', '(\w+)'", text), ['test', 'ls'])
        # The extra rule is copied into a throwaway project, never into the repository's dbt folder.
        self.assertIn("tempfile.TemporaryDirectory(prefix='session05-dbt-')", text)
        self.assertIn("shutil.copy(RULE, project / 'tests' / RULE.name)", text)

    def test_rule_is_a_singular_test_on_gold(self):
        rule = (LAB / 'rules/net_paid_not_negative.sql').read_text()
        body = re.sub(r'--[^\n]*', '', rule)
        self.assertRegex(body.strip(), r"^select [\w, ]+\s+from \{\{ ref\('mart_order_settlement'\) \}\}\s+where net_paid < 0$")

    def test_gold_trace_rejects_bad_arguments(self):
        for args in (['trace', "s05-x'1"], ['check', 's05-run-1'], ['wait'], ['wait', 's05-run-1', '--suffix', 'x1'],
                     ['wait', 's05-run-1', '--events', '50'], ['trace', 's05-run-1', '--timeout', '999']):
            with self.subTest(args=args):
                run = subprocess.run(['python3', str(LAB / 'gold_trace.py'), *args], capture_output=True, text=True)
                self.assertEqual(run.returncode, 2)


class DemoTests(unittest.TestCase):
    files = ('demo-order.sql', 'demo-overrefund.sql', 'demo-revert.sql')

    def test_demo_sql_touches_only_rows_of_the_new_key(self):
        found = [s for f in self.files for s in sql_statements(LAB / 'sql' / f) if s not in ('BEGIN', 'COMMIT')]
        self.assertEqual([s.split()[0] + ' ' + s.split()[1 if s.startswith('UPDATE') else 2] for s in found],
                         ['INSERT orders', 'INSERT payments', 'INSERT refunds', 'INSERT refunds',
                          'UPDATE refunds', 'UPDATE refunds'])
        for sql in found:
            with self.subTest(sql=sql[:30]):
                self.assertNotRegex(sql, r'(?i)\b(delete|truncate|drop|alter|on conflict)\b')
                self.assertNotIn("'s01-", sql)
                self.assertRegex(sql, r":'namespace' \|\| '-(o1|p1|r1|r2)'")
        for sql in found[-2:]:
            self.assertTrue(sql.endswith("WHERE refund_id = :'namespace' || '-r2'"))
        self.assertIn('now()', (LAB / 'sql/demo-order.sql').read_text())

    def test_demo_amounts_tell_the_story(self):
        self.assertIn("'-r1', :'namespace' || '-p1', 20000", (LAB / 'sql/demo-order.sql').read_text())
        self.assertIn("'-r2', :'namespace' || '-p1', 10000", (LAB / 'sql/demo-order.sql').read_text())
        self.assertIn('SET amount = 90000', (LAB / 'sql/demo-overrefund.sql').read_text())
        self.assertIn('SET amount = 10000', (LAB / 'sql/demo-revert.sql').read_text())

    def test_demo_uses_a_fresh_s05_key_and_checks_it_first(self):
        text = (LAB / 'demo.sh').read_text()
        self.assertIn('s05-$(date -u +%Y%m%d-%H%M%S)', text)
        order = [text.index(x) for x in ('exists=$(', 'demo-order.sql', 'demo-overrefund.sql', 'demo-revert.sql')]
        self.assertEqual(order, sorted(order))
        self.assertIn('pipeline.py --silver-only', text)
        self.assertIn('dbt build --project-dir dbt --profiles-dir dbt', text)
        self.assertNotRegex(text, r'session0[13]/(demo|lab)\.sh|flink_state|stop\.sh|bootstrap|--full-refresh')

    def test_demo_rejects_bad_keys_before_docker(self):
        for args in (['s01-demo-d'], ["s05-x'1"], ['s05-ok', 'extra'], ['s05-run-r1']):
            with self.subTest(args=args):
                run = subprocess.run([str(LAB / 'demo.sh'), *args], capture_output=True, text=True)
                self.assertEqual(run.returncode, 2)


if __name__ == '__main__':
    unittest.main()
