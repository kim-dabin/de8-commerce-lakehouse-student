"""실제 UI의 5회차 SQL을 검사해요. Spark 실행 확인은 별도로 필요해요."""
import json
from pathlib import Path
import re
import unittest

from tools.explorer.app.sql_guard import validate_sql

ROOT = Path(__file__).resolve().parents[3]

# 수업 순서대로 적어요. Explorer 목록도 같은 순서여야 해요.
CLASS_ORDER = [
    "5회차 · 층별 행 수 · Silver 현재 상태·Silver core·Gold",
    "5회차 · 층별 마지막 갱신 · Bronze·Silver·Gold commit 시각",
    "5회차 · 철회·정정 사례 추적 · Silver 현재 상태 → Silver core → Gold",
    "5회차 · Gold 다시 계산 · Silver 현재 상태로 대조",
    "5회차 · Gold 빌드 이력 · dbt 실행마다 새 snapshot",
    "5회차 · 조인 전에 묶기 · 먼저 조인하면 결제액이 부풂",
    "5회차 · 일별 마트 · 주문 마트 합계와 대조",
    "5회차 · 테스트 규칙을 SQL로 · 0행이면 통과",
    "5회차 · 새 사례 · demo.sh가 만든 s05- 키",
]
SILVER_GOLD = (r"^lake\.(silver\.(orders|payments|refunds|dim_order|fct_payment|fct_refund)"
               r"|gold\.(mart_order_settlement|mart_daily_settlement))(\.snapshots)?$")


def lesson_examples():
    html = (ROOT / "tools/explorer/app/static/index.html").read_text()
    block = html.split("const examples=[", 1)[1].split("\n];", 1)[0]
    return [json.loads(line.strip().rstrip(",")) for line in block.splitlines()
            if line.strip().startswith('["5회차 ·')]


def example(part):
    return next(sql for name, sql in lesson_examples() if part in name)


def sources(sql):
    # CTE names (o, p, paid, refunded, e) and derived tables are not lake tables.
    ctes = set(re.findall(r"(\w+) AS \(", sql))
    found = re.findall(r"\b(?:FROM|JOIN)\s+([\w.]+)", sql, re.IGNORECASE)
    return [s for s in found if s not in ctes]


class Session05ExamplesTests(unittest.TestCase):
    def test_names_follow_class_order(self):
        self.assertEqual([name for name, _ in lesson_examples()], CLASS_ORDER)

    def test_guard_and_silver_gold_scope(self):
        for name, sql in lesson_examples():
            with self.subTest(name=name):
                validate_sql(sql)
                self.assertRegex(sql, r"^(SELECT|WITH) ")
                self.assertNotRegex(sql, r"(?i)\bCALL\b|\.changes|VERSION AS OF|[;{}]")
                found = sources(sql)
                self.assertTrue(found)
                for source in found:
                    if source.startswith("lake.bronze."):
                        # Only the freshness example reads Bronze, and only its snapshot metadata.
                        self.assertIn("마지막 갱신", name)
                        self.assertRegex(source, r"^lake\.bronze\.(orders|payments|refunds)\.snapshots$")
                    else:
                        self.assertRegex(source, SILVER_GOLD)

    def test_recompute_uses_the_gold_rules(self):
        # The recomputation must apply the same rules as dbt/models: no deletes, success only,
        # refunds counted only through a counted payment.
        sql = example("Gold 다시 계산")
        for needed in ("FROM lake.silver.orders WHERE NOT is_deleted",
                       "WHERE NOT is_deleted AND status = 'success'",
                       "JOIN p ON p.payment_id = r.payment_id WHERE NOT r.is_deleted AND r.status = 'success'",
                       "FULL OUTER JOIN lake.gold.mart_order_settlement", "'Gold에 없음'"):
            with self.subTest(needed=needed):
                self.assertIn(needed, sql)
        mart = (ROOT / "dbt/models/gold/mart_order_settlement.sql").read_text()
        self.assertIn("where status='success' and payment_status='success'", mart)
        self.assertIn("coalesce(p.paid,0)-coalesce(r.refunded,0) net_paid", mart)

    def test_rule_examples_match_the_dbt_tests(self):
        sql = example("테스트 규칙을 SQL로")
        balance = (ROOT / "dbt/tests/settlement_balance.sql").read_text()
        self.assertIn("where net_paid != paid-refunded or paid < 0 or refunded < 0", balance)
        self.assertIn("WHERE net_paid != paid - refunded OR paid < 0 OR refunded < 0", sql)
        rule = (ROOT / "labs/session05/rules/net_paid_not_negative.sql").read_text()
        self.assertIn("where net_paid < 0", rule)
        self.assertIn("WHERE net_paid < 0", sql)
        self.assertFalse((ROOT / "dbt/tests/net_paid_not_negative.sql").exists())

    def test_fan_out_example_joins_before_aggregating(self):
        sql = example("조인 전에 묶기")
        self.assertIn("count(*) joined_rows, sum(p.amount) joined_paid", sql)
        self.assertIn("LEFT JOIN lake.silver.fct_refund f ON f.payment_id = p.payment_id", sql)

    def test_examples_use_the_session01_cases_and_demo_keys(self):
        text = "\n".join(sql for _, sql in lesson_examples())
        for key in ("s01-demo-c-r1", "s01-demo-u-r1", "s01-demo-d-r1", "s05-%"):
            with self.subTest(key=key):
                self.assertIn(key, text)


if __name__ == "__main__":
    unittest.main()
