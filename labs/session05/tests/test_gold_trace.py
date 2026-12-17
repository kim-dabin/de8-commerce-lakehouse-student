"""Metric rules and SQL shape of gold_trace.py, no services."""
from pathlib import Path
import re
import sys
import unittest

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from labs.session05.gold_trace import (NAMESPACE, check_sql, core_sql, expected_settlement, freshness_sql,
                                       gold_sql, state_sql, wait_sql)
from tools.explorer.app.sql_guard import validate_sql


def payment(pid, amount=100000, status='success', deleted=False):
    return {'payment_id': pid, 'order_id': 'o1', 'amount': amount, 'status': status, 'is_deleted': deleted}


def refund(rid, amount, pid='p1', status='success', deleted=False):
    return {'refund_id': rid, 'payment_id': pid, 'amount': amount, 'status': status, 'is_deleted': deleted}


class ExpectedSettlementTests(unittest.TestCase):
    def test_session01_cases(self):
        self.assertEqual(expected_settlement([payment('p1')], [refund('r1', 20000)]),
                         {'paid': 100000, 'refunded': 20000, 'net_paid': 80000})
        self.assertEqual(expected_settlement([payment('p1')], [refund('r1', 30000)])['net_paid'], 70000)
        # Withdrawn refund: Silver keeps the row with is_deleted, the metric drops it.
        self.assertEqual(expected_settlement([payment('p1')], [refund('r1', 30000, deleted=True)])['net_paid'], 100000)

    def test_demo_steps(self):
        partial = [refund('r1', 20000), refund('r2', 10000)]
        self.assertEqual(expected_settlement([payment('p1')], partial)['net_paid'], 70000)
        over = [refund('r1', 20000), refund('r2', 90000)]
        self.assertEqual(expected_settlement([payment('p1')], over),
                         {'paid': 100000, 'refunded': 110000, 'net_paid': -10000})

    def test_refunds_count_only_through_a_counted_payment(self):
        self.assertEqual(expected_settlement([payment('p1', status='failed')], [refund('r1', 20000)]),
                         {'paid': 0, 'refunded': 0, 'net_paid': 0})
        self.assertEqual(expected_settlement([payment('p1', deleted=True)], [refund('r1', 20000)])['refunded'], 0)
        self.assertEqual(expected_settlement([payment('p1')], [refund('r1', 20000, status='pending')])['refunded'], 0)

    def test_rules_match_the_dbt_models(self):
        mart = (ROOT / 'dbt/models/gold/mart_order_settlement.sql').read_text()
        self.assertIn("where status='success' group by order_id", mart)
        self.assertIn("where status='success' and payment_status='success'", mart)
        for model in ('dim_order', 'fct_payment', 'fct_refund'):
            with self.subTest(model=model):
                self.assertIn('where not', (ROOT / f'dbt/models/silver/{model}.sql').read_text())


class SqlTests(unittest.TestCase):
    def all_sql(self):
        return [*state_sql('s01-demo-d').values(), *core_sql('s01-demo-d').values(), gold_sql('s01-demo-d'),
                check_sql(), freshness_sql(), wait_sql('s05-run-1', 'refunds', 'r2')]

    def test_every_query_passes_the_explorer_guard(self):
        for sql in self.all_sql():
            with self.subTest(sql=sql[:40]):
                validate_sql(sql)

    def test_queries_read_lake_tables_only(self):
        ctes = {'o', 'p', 'paid', 'refunded', 'e'}
        for sql in self.all_sql():
            for source in re.findall(r'\b(?:FROM|JOIN)\s+([\w.]+)', sql):
                if source in ctes:
                    continue
                with self.subTest(source=source):
                    self.assertRegex(source, r'^lake\.(bronze|silver|gold)\.\w+(\.snapshots)?$')

    def test_trace_uses_the_key_of_one_order(self):
        self.assertIn("order_id = 's01-demo-d-o1'", gold_sql('s01-demo-d'))
        self.assertIn("WHERE order_id = 's01-demo-d-o1'", state_sql('s01-demo-d')['refunds'])
        self.assertIn("= 's05-run-1-r2'", wait_sql('s05-run-1', 'refunds', 'r2'))

    def test_freshness_covers_every_layer(self):
        sql = freshness_sql()
        for table in ('lake.bronze.refunds', 'lake.silver.refunds', 'lake.silver.fct_refund',
                      'lake.gold.mart_order_settlement', 'lake.gold.mart_daily_settlement'):
            with self.subTest(table=table):
                self.assertIn(f'FROM {table}.snapshots', sql)

    def test_namespace_pattern_blocks_sql_literals(self):
        for good in ('s01-demo-d', 's05-20261220-110512', 's05-my-run-1', 's03-live-214008'):
            self.assertRegex(good, f'^{NAMESPACE}$')
        for bad in ("s05-x'or'1", 's02-demo-d', 's05-AB', 's05-a', 's05-a b c'):
            self.assertNotRegex(bad, f'^{NAMESPACE}$')


if __name__ == '__main__':
    unittest.main()
