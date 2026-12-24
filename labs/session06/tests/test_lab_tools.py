"""lab.sh writes only new s06- keys and the lab table; checked from the files, no services."""
from pathlib import Path
import re
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[3]
LAB = ROOT / 'labs/session06'


def sql_statements(path):
    sql = re.sub(r'--[^\n]*', '', path.read_text())
    return [' '.join(s.split()) for s in sql.split(';') if s.strip()]


class LabShTests(unittest.TestCase):
    def test_lab_sh_runs_only_the_session_tools_and_the_common_refresh(self):
        text = (LAB / 'lab.sh').read_text()
        self.assertEqual(set(re.findall(r'python ([\w/.]+)', text)),
                         {'labs/session06/late_changes.py', 'labs/session06/contract_lineage.py', 'scripts/pipeline.py'})
        self.assertIn('scripts/pipeline.py --silver-only', text)
        self.assertEqual(re.findall(r'runner dbt (\w+)', text), ['build'])
        self.assertEqual(set(re.findall(r'labs/session06/sql/([\w-]+\.sql)', text)),
                         {'late-order.sql', 'late-refund.sql', 'late-cancel.sql'})
        for word in ('DELETE', 'TRUNCATE', 'DROP', 'bootstrap', 'stop.sh', 'flink_state', 'down -v'):
            with self.subTest(word=word):
                self.assertNotIn(word, text)
        # Other sessions' tools are only named in hints, never run.
        self.assertEqual(re.findall(r'session0[1-5]/\w+\.\w+', text), [])

    def test_writes_check_the_key_first(self):
        text = (LAB / 'lab.sh').read_text()
        order = [text.index(x) for x in ('orders=$(value', 'late-order.sql', 'refund_id = ', 'late-refund.sql',
                                         'late-cancel.sql')]
        self.assertEqual(order, sorted(order))
        # The snapshot is read before the source changes, and the diff reads it back after dbt build.
        self.assertLess(text.index('before=$("${part1[@]}" snapshot)'), text.index('late-refund.sql'))
        self.assertIn('diff "$namespace" --since "$before"', text)

    def test_lab_sh_rejects_unknown_input_before_docker(self):
        cases = (['bad-namespace', 'trace'], ['s05-demo-d', 'trace'], ['s06-late-1', 'build'], ['s06-late-1'],
                 ['s06-late-1', 'order', 'extra'], ['incremental', '--lookback'], ['incremental', '--lookback', '0'],
                 ['incremental', '40'], ['incremental', '--lookback', '1000'], ['full-refresh', 'x'],
                 ['contract-break'], ['contract-break', 'drop'], ['contract-ok', 'x'], ['lineage'],
                 ['lineage', 'orders'], ['compare', 'x'], ["s06-x'1", 'order'])
        for args in cases:
            with self.subTest(args=args):
                run = subprocess.run([str(LAB / 'lab.sh'), *args], capture_output=True, text=True)
                self.assertEqual(run.returncode, 2)
                self.assertTrue(run.stderr)

    def test_lab_sh_mistakes_show_the_command_to_type(self):
        cases = {('order', 's06-late-1'): './labs/session06/lab.sh s06-late-1 order',
                 ('s06-late-1-o1', 'trace'): './labs/session06/lab.sh s06-late-1 trace',
                 ('lake.gold.mart_daily_settlement',): 's06-late-1처럼',
                 ('lineage', 'lake.silver.payments'): './labs/session06/lab.sh lineage fct_payment',
                 ('s06-late-1',): './labs/session06/lab.sh s06-late-1 order',
                 ('incremental', '3'): './labs/session06/lab.sh incremental --lookback 40',
                 ('contract-break',): './labs/session06/lab.sh contract-break type',
                 (): './labs/session06/lab.sh full-refresh'}
        for args, hint in cases.items():
            with self.subTest(args=args):
                run = subprocess.run([str(LAB / 'lab.sh'), *args], capture_output=True, text=True)
                self.assertEqual(run.returncode, 2)
                self.assertIn(hint, run.stderr)

    def test_scripts_lab_sh_points_to_the_session_tool(self):
        for args in (['incremental'], ['s06-late-1', 'order'], ['contract-break', 'type'], ['lineage', 'fct_payment']):
            with self.subTest(args=args):
                run = subprocess.run(['./lab.sh', *args], cwd=ROOT / 'scripts', capture_output=True, text=True)
                self.assertEqual(run.returncode, 2)
                self.assertIn('./labs/session06/lab.sh incremental', run.stderr)

    def test_usage_lists_part_one_before_part_two(self):
        run = subprocess.run([str(LAB / 'lab.sh')], capture_output=True, text=True)
        self.assertLess(run.stderr.index('1부'), run.stderr.index('2부'))
        self.assertLess(run.stderr.index('full-refresh'), run.stderr.index('contract-break'))


class SourceSqlTests(unittest.TestCase):
    files = ('late-order.sql', 'late-refund.sql', 'late-cancel.sql')

    def test_sql_touches_only_rows_of_the_new_key(self):
        found = [s for f in self.files for s in sql_statements(LAB / 'sql' / f) if s not in ('BEGIN', 'COMMIT')]
        self.assertEqual([s.split()[0] + ' ' + s.split()[1 if s.startswith('UPDATE') else 2] for s in found],
                         ['INSERT orders', 'INSERT payments', 'INSERT refunds', 'UPDATE payments'])
        for sql in found:
            with self.subTest(sql=sql[:30]):
                self.assertNotRegex(sql, r'(?i)\b(delete|truncate|drop|alter|on conflict)\b')
                self.assertRegex(sql, r":'namespace' \|\| '-(o1|p1|r1)'")
        self.assertTrue(found[-1].endswith("WHERE payment_id = :'namespace' || '-p1'"))

    def test_the_order_date_is_a_fixed_past_date(self):
        text = (LAB / 'sql/late-order.sql').read_text()
        self.assertIn("TIMESTAMPTZ '2026-12-01 03:00:00+00'", text)
        self.assertNotIn('now()', text)
        self.assertIn("100000, 'success'", text)
        self.assertIn("30000, 'success'", (LAB / 'sql/late-refund.sql').read_text())
        self.assertIn("SET status = 'cancelled'", (LAB / 'sql/late-cancel.sql').read_text())


class LabModelTests(unittest.TestCase):
    def test_incremental_model_merges_on_order_date_with_a_lookback(self):
        sql = (LAB / 'models/daily_settlement_incremental.sql').read_text()
        self.assertIn("materialized='incremental', incremental_strategy='merge', unique_key='order_date'", sql)
        self.assertIn("schema='session06'", sql)
        self.assertIn("{% if is_incremental() %}", sql)
        self.assertIn("where order_date >= date_sub(current_date(), {{ var('lookback_days', 3) }})", sql)
        self.assertIn("from {{ ref('mart_order_settlement') }}", sql)

    def test_incremental_model_computes_like_the_daily_mart(self):
        lab = (LAB / 'models/daily_settlement_incremental.sql').read_text()
        daily = (ROOT / 'dbt/models/gold/mart_daily_settlement.sql').read_text()
        for part in ('count(*) order_count, sum(paid) paid', 'sum(refunded) refunded, sum(net_paid) net_paid',
                     "from {{ ref('mart_order_settlement') }}", 'group by order_date'):
            with self.subTest(part=part):
                self.assertIn(part, ' '.join(lab.split()))
                self.assertIn(part, ' '.join(daily.split()))

    def test_lab_model_is_not_in_the_common_project(self):
        # Adding it to dbt/ would change the session 5 counts (5 models, 15 tests, PASS=20).
        self.assertFalse(list((ROOT / 'dbt').rglob('daily_settlement_incremental*')))
        self.assertEqual(len(list((ROOT / 'dbt/models').rglob('*.sql'))), 5)
        self.assertNotIn('session06', (ROOT / 'dbt/dbt_project.yml').read_text())


if __name__ == '__main__':
    unittest.main()
