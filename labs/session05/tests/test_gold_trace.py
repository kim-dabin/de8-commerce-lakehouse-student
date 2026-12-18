"""Metric rules and SQL shape of gold_trace.py, no services."""
from pathlib import Path
import re
import sys
import unittest

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from labs.session05.gold_trace import (NAMESPACE, check_sql, core_sql, dag_summary, expected_settlement,
                                       freshness_sql, gold_sql, render_check, render_dag, render_freshness,
                                       render_trace, render_wait, state_sql, wait_sql)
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


class RenderTests(unittest.TestCase):
    """The short default output; --json keeps every field."""

    def trace_data(self, gold, verdict):
        return {'order_id': 's05-run-1-o1',
                'silver_state': {'orders': [{'order_id': 's05-run-1-o1', 'status': 'confirmed', 'is_deleted': False}],
                                 'payments': [payment('s05-run-1-p1')],
                                 'refunds': [refund('s05-run-1-r1', 20000), refund('s05-run-1-r2', 10000)]},
                'silver_core': {'dim_order': [], 'fct_payment': [], 'fct_refund': []},
                'gold': gold, 'expected_from_silver': {'paid': 100000, 'refunded': 30000, 'net_paid': 70000},
                'verdict': verdict}

    def test_trace_before_dbt_says_gold_is_missing(self):
        text = '\n'.join(render_trace(self.trace_data(None, 'Gold has no row yet; run dbt after the Silver refresh')))
        self.assertIn('Gold mart_order_settlement: (없음)', text)
        self.assertIn('Silver로 다시 계산: paid 100,000 · refunded 30,000 · net_paid 70,000', text)
        self.assertIn('dbt build를 실행해야', text)
        self.assertEqual(text.count('(없음)'), 4)
        self.assertNotIn('{', text)

    def test_trace_after_wrong_correction_shows_the_negative_amount(self):
        gold = {'order_id': 's05-run-1-o1', 'order_date': '2026-12-19', 'paid': 100000, 'refunded': 110000,
                'net_paid': -10000, 'mart_built_at': '2026-12-19 01:02:03.456'}
        text = '\n'.join(render_trace(self.trace_data(gold, 'Gold differs from Silver; Gold was built from an older Silver or the rules changed')))
        self.assertIn('net_paid -10,000', text)
        self.assertIn('2026-12-19 01:02:03', text)
        self.assertIn('판정: 달라요', text)

    def test_check_counts_each_result(self):
        data = {'orders': 3, 'not_same': 1, 'by_result': {'same': 2, 'different': 0, 'missing_in_gold': 1,
                                                          'missing_in_silver': 0},
                'rows_not_same': [{'order_id': 's05-run-1-o1', 'result': 'missing_in_gold', 'expected_net_paid': 70000,
                                   'gold_net_paid': None}]}
        text = '\n'.join(render_check(data))
        self.assertIn('주문 3건: 같음 2 · 다름 0 · Gold에 없음 1 · Silver에 없음 0', text)
        self.assertRegex(text, r's05-run-1-o1\s+Gold에 없음\s+70,000\s+-')

    def test_freshness_and_wait_are_one_line_per_table(self):
        data = {'tables': [{'layer': '4 Gold', 'table_name': 'lake.gold.mart_order_settlement',
                            'last_commit': '2026-12-19 01:02:03.4', 'last_data_commit': None, 'snapshots': 3}]}
        lines = render_freshness(data)
        self.assertEqual(len(lines), 4)
        self.assertRegex(lines[2], r'^Gold\s+lake\.gold\.mart_order_settlement\s+2026-12-19 01:02:03\s+-\s+3$')
        self.assertEqual(render_wait({'key': 's05-run-1-r2', 'table': 'lake.bronze.refunds', 'events': 2,
                                      'waited_seconds': 0.05}),
                         ['lake.bronze.refunds에 s05-run-1-r2 이벤트 2개 보여요 (0.05초 기다림)'])

    def test_dag_puts_models_in_run_order(self):
        nodes = [
            {'name': 'mart_order_settlement', 'resource_type': 'model', 'unique_id': 'model.cdc_study.mart_order_settlement',
             'config': {'schema': 'gold'}, 'depends_on': {'nodes': ['model.cdc_study.dim_order', 'model.cdc_study.fct_refund']}},
            {'name': 'fct_refund', 'resource_type': 'model', 'unique_id': 'model.cdc_study.fct_refund',
             'config': {'schema': 'silver'}, 'depends_on': {'nodes': ['source.cdc_study.silver.refunds',
                                                                      'model.cdc_study.fct_payment']}},
            {'name': 'fct_payment', 'resource_type': 'model', 'unique_id': 'model.cdc_study.fct_payment',
             'config': {'schema': 'silver'}, 'depends_on': {'nodes': ['source.cdc_study.silver.payments']}},
            {'name': 'dim_order', 'resource_type': 'model', 'unique_id': 'model.cdc_study.dim_order',
             'config': {'schema': 'silver'}, 'depends_on': {'nodes': ['source.cdc_study.silver.orders']}},
            {'name': 'refunds', 'resource_type': 'source', 'unique_id': 'source.cdc_study.silver.refunds'},
            {'name': 'settlement_balance', 'resource_type': 'test', 'unique_id': 'test.cdc_study.settlement_balance',
             'depends_on': {'nodes': ['model.cdc_study.mart_order_settlement']}},
        ]
        data = dag_summary(nodes)
        order = [m['name'] for m in data['models']]
        self.assertLess(order.index('fct_payment'), order.index('fct_refund'))
        self.assertEqual(order[-1], 'mart_order_settlement')
        self.assertEqual(data['sources'], ['silver.refunds'])
        text = '\n'.join(render_dag(data))
        self.assertIn('source 1개 · 모델 4개 · 테스트 1개', text)
        self.assertRegex(text, r'silver\.fct_refund\s+silver\.refunds, fct_payment')
        self.assertRegex(text, r'settlement_balance\s+mart_order_settlement')


if __name__ == '__main__':
    unittest.main()
