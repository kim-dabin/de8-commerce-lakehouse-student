"""Pure parts of late_changes.py and contract_lineage.py; no Spark, no dbt."""
from pathlib import Path
import re
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[3]
LAB = ROOT / 'labs/session06'
sys.path.insert(0, str(LAB))

import contract_lineage  # noqa: E402
import late_changes  # noqa: E402


def day(paid, refunded, count=1, date='2026-12-01'):
    return {'order_date': date, 'order_count': count, 'paid': paid, 'refunded': refunded, 'net_paid': paid - refunded}


class LateChangesTests(unittest.TestCase):
    def test_changed_columns(self):
        self.assertEqual(late_changes.changed_columns(day(100000, 0), day(100000, 30000)), ['refunded', 'net_paid'])
        self.assertEqual(late_changes.changed_columns(day(100000, 30000), day(0, 0)), ['paid', 'refunded', 'net_paid'])
        self.assertEqual(late_changes.changed_columns(day(1, 0), None), [])

    def test_diff_shows_the_date_and_each_column_from_and_to(self):
        data = {'order': {'order_id': 's06-late-1-o1', 'paid': 100000, 'refunded': 30000, 'net_paid': 70000},
                'order_date': '2026-12-01', 'before': day(100000, 0), 'after': day(100000, 30000),
                'before_snapshot': {'snapshot_id': 1, 'committed_at': '2026-12-24 00:00:00'},
                'after_snapshot': {'snapshot_id': 2, 'committed_at': '2026-12-24 00:01:00'},
                'changed': ['refunded', 'net_paid'], 'other_days_changed': [], 'days_compared': 4}
        text = '\n'.join(late_changes.render_diff(data))
        self.assertIn('바뀐 열 (2026-12-01): refunded 0 → 30,000, net_paid 100,000 → 70,000', text)
        self.assertIn('-30,000', text)
        self.assertIn('다른 날짜: 4일 중 바뀐 날짜 없음', text)

    def test_compare_explains_how_to_reach_an_old_date(self):
        row = {'order_date': '2026-12-01', 'result': 'different', 'inc_net_paid': 100000, 'full_net_paid': 70000,
               'inc_refunded': 0, 'full_refunded': 30000, 'recomputed_last_run': False}
        data = {'dates': 1, 'by_result': {'same': 0, 'different': 1, 'missing_in_incremental': 0,
                                          'missing_in_full': 0},
                'rows': [row], 'lookback_needed': 23,
                'run': {'full_refresh': False, 'first_run': False, 'lookback_days': 3, 'window_start': '2026-12-21',
                        'dbt': 'Done. PASS=1 WARN=0 ERROR=0 SKIP=0', 'seconds': 3.2}}
        text = '\n'.join(late_changes.render_compare(data))
        self.assertIn('다시 본 기간 2026-12-21 이후 주문일 (lookback_days 3)', text)
        self.assertIn('2026-12-01  다름', text)
        self.assertIn('./labs/session06/lab.sh incremental --lookback 23 이상', text)
        self.assertIn('./labs/session06/lab.sh full-refresh', text)

    def test_sql_reads_only_and_time_travel_uses_a_number(self):
        self.assertEqual(late_changes.daily_sql(version='123', day='2026-12-01'),
                         'SELECT order_date, order_count, paid, refunded, net_paid FROM lake.gold.mart_daily_settlement '
                         "VERSION AS OF 123 WHERE order_date = DATE'2026-12-01' ORDER BY order_date")
        with self.assertRaises(ValueError):
            late_changes.daily_sql(version='1; DROP TABLE x')
        text = (LAB / 'late_changes.py').read_text()
        self.assertNotRegex(text, r'(?i)\b(insert|update|merge|delete|create|drop|alter|truncate|call)\s+(into|table|from|lake)')
        self.assertIn("tempfile.TemporaryDirectory(prefix='session06-dbt-')", text)
        self.assertIn("shutil.copytree(MODELS, project / 'models' / 'session06')", text)
        self.assertEqual(re.findall(r"\['dbt', '(\w+)'", text), ['run'])

    def test_rejects_bad_arguments(self):
        for args in (['trace'], ['trace', "s06-x'1"], ['diff', 's06-late-1'], ['compare', 's06-late-1'],
                     ['incremental', '--lookback', '0'], ['wait', 's06-late-1', '--suffix', 'x1'],
                     ['history', 's06-late-1', '--limit', '50']):
            with self.subTest(args=args):
                run = subprocess.run([sys.executable, str(LAB / 'late_changes.py'), *args], capture_output=True, text=True)
                self.assertEqual(run.returncode, 2)


NODES = [
    {'unique_id': 'source.cdc_study.silver.payments', 'name': 'payments', 'resource_type': 'source',
     'depends_on': {}, 'config': {}},
    {'unique_id': 'model.cdc_study.fct_payment', 'name': 'fct_payment', 'resource_type': 'model',
     'depends_on': {'nodes': ['source.cdc_study.silver.payments']},
     'config': {'schema': 'silver', 'materialized': 'table', 'contract': {'enforced': True}, 'meta': {'role': 'fact'}},
     'columns': {'payment_id': {'data_type': 'string'}, 'amount': {'data_type': 'bigint'}}},
    {'unique_id': 'model.cdc_study.mart_order_settlement', 'name': 'mart_order_settlement', 'resource_type': 'model',
     'depends_on': {'nodes': ['model.cdc_study.fct_payment']}, 'config': {'schema': 'gold'}},
    {'unique_id': 'model.cdc_study.mart_daily_settlement', 'name': 'mart_daily_settlement', 'resource_type': 'model',
     'depends_on': {'nodes': ['model.cdc_study.mart_order_settlement']}, 'config': {'schema': 'gold'}},
    {'unique_id': 'test.cdc_study.unique_fct_payment_payment_id', 'name': 'unique_fct_payment_payment_id',
     'resource_type': 'test', 'depends_on': {'nodes': ['model.cdc_study.fct_payment']}},
]


class ContractLineageTests(unittest.TestCase):
    def test_lineage_levels_contract_and_tests(self):
        data = contract_lineage.lineage_summary(NODES, 'fct_payment')
        self.assertEqual(data['model'], 'silver.fct_payment')
        self.assertEqual(data['upstream'], [['source silver.payments']])
        self.assertEqual(data['downstream'], [['gold.mart_order_settlement'], ['gold.mart_daily_settlement']])
        self.assertTrue(data['contract_enforced'])
        self.assertEqual(data['columns'], [{'name': 'payment_id', 'data_type': 'string'},
                                           {'name': 'amount', 'data_type': 'bigint'}])
        self.assertEqual(data['tests'], ['unique_fct_payment_payment_id'])
        text = '\n'.join(contract_lineage.render_lineage(data))
        self.assertIn('2단계  gold.mart_daily_settlement', text)
        self.assertIn('카탈로그(OpenMetadata)', text)

    def test_contract_error_keeps_the_table_and_drops_the_call_stack(self):
        lines = ['14:50:38  [ERROR]: in model fct_payment (models/silver/fct_payment.sql)',
                 '  Compilation Error in model fct_payment (models/silver/fct_payment.sql)',
                 '  This model has an enforced contract that failed.', '',
                 '  | amount      | STRING_TYPE     | BIGINT_TYPE   | data type mismatch |',
                 '  > in macro assert_columns_equivalent (macros/relations/column/columns_spec_ddl.sql)',
                 '  | not this |']
        kept = contract_lineage.contract_lines(contract_lineage.clean('\n'.join(lines)))
        self.assertEqual(kept[0], '[ERROR]: in model fct_payment (models/silver/fct_payment.sql)')
        self.assertIn('| amount      | STRING_TYPE     | BIGINT_TYPE   | data type mismatch |', kept)
        self.assertNotIn('', kept)
        self.assertFalse(any('macro' in k or 'not this' in k for k in kept))

    def test_breaks_change_one_select_line_in_a_copy(self):
        model = (ROOT / 'dbt/models/silver/fct_payment.sql').read_text()
        self.assertEqual(model.count(contract_lineage.MODEL_SQL), 1)
        self.assertEqual(set(contract_lineage.BREAKS), {'type', 'rename'})
        text = (LAB / 'contract_lineage.py').read_text()
        self.assertIn("tempfile.TemporaryDirectory(prefix='session06-contract-')", text)
        self.assertIn("dbt(['run', '--select', 'fct_payment'], str(project))", text)
        # contract-ok is the only command that builds from the repository project, and only fct_payment.
        self.assertEqual(re.findall(r"dbt\(\['build'[^)]*\)", text), ["dbt(['build', '--select', 'fct_payment'])"])
        silver = (ROOT / 'dbt/models/silver/_silver__models.yml').read_text()
        self.assertIn('      - name: amount\n        data_type: bigint\n        description: Payment amount in KRW.',
                      silver)

    def test_rejects_bad_arguments(self):
        for args in (['contract-break'], ['contract-break', 'drop'], ['contract-ok', 'x'], ['lineage', 'orders']):
            with self.subTest(args=args):
                run = subprocess.run([sys.executable, str(LAB / 'contract_lineage.py'), *args],
                                     capture_output=True, text=True)
                self.assertEqual(run.returncode, 2)


if __name__ == '__main__':
    unittest.main()
