"""실제 UI의 6회차 SQL을 검사해요. Spark 실행 확인은 별도로 필요해요."""
import json
from pathlib import Path
import re
import unittest

from tools.explorer.app.sql_guard import validate_sql

ROOT = Path(__file__).resolve().parents[3]

# 수업 순서대로 적어요(1부 12/27, 2부 1/1). Explorer 목록도 같은 순서여야 해요.
CLASS_ORDER = [
    "6회차 · 1부 · 지난 날짜 주문 · s06- 키의 주문일과 Gold 금액",
    "6회차 · 1부 · 소급 정정 · 2026-12-01 일별 Gold와 주문별 금액",
    "6회차 · 1부 · 보고했던 숫자 · 일별 Gold는 dbt 실행마다 새 snapshot",
    "6회차 · 1부 · 증분과 전체 · 날짜별 대조",
    "6회차 · 1부 · 증분 테이블 이력 · merge와 full-refresh",
    "6회차 · 2부 · 계약이 지키는 열 · fct_payment 열 이름과 타입",
    "6회차 · 2부 · 계약 실패 전후 · fct_payment snapshot",
    "6회차 · 2부 · 계보를 데이터로 · 결제 한 건이 닿는 Gold 행",
]
TABLES = (r"^lake\.(silver\.(orders|payments|refunds|dim_order|fct_payment|fct_refund)"
          r"|gold\.(mart_order_settlement|mart_daily_settlement)"
          r"|session06\.daily_settlement_incremental)(\.snapshots)?$")


def lesson_examples():
    html = (ROOT / "tools/explorer/app/static/index.html").read_text()
    block = html.split("const examples=[", 1)[1].split("\n];", 1)[0]
    return [json.loads(line.strip().rstrip(",")) for line in block.splitlines()
            if line.strip().startswith('["6회차 ·')]


def example(part):
    return next(sql for name, sql in lesson_examples() if part in name)


def sources(sql):
    found = re.findall(r"\b(?:FROM|JOIN|TABLE)\s+([\w.]+)", sql, re.IGNORECASE)
    return [s for s in found if "." in s]


class Session06ExamplesTests(unittest.TestCase):
    def test_names_follow_class_order_part_one_first(self):
        self.assertEqual([name for name, _ in lesson_examples()], CLASS_ORDER)

    def test_guard_and_scope(self):
        for name, sql in lesson_examples():
            with self.subTest(name=name):
                validate_sql(sql)
                self.assertRegex(sql, r"^(SELECT|WITH|DESCRIBE TABLE) ")
                self.assertNotRegex(sql, r"(?i)\bCALL\b|\bMERGE\b|\bALTER\b|\.changes|[;{}]")
                found = sources(sql)
                self.assertTrue(found)
                for source in found:
                    self.assertRegex(source, TABLES)

    def test_part_one_does_not_need_part_two_tables(self):
        # 1부만 끝내도 결과가 맞아야 해요. 1부 예제는 계약·계보 도구가 만드는 것을 읽지 않아요.
        for name, sql in lesson_examples():
            if "· 1부 ·" in name:
                with self.subTest(name=name):
                    self.assertNotIn("fct_payment.snapshots", sql)
                    self.assertNotIn("DESCRIBE", sql)

    def test_compare_uses_the_daily_mart_columns(self):
        sql = example("증분과 전체")
        self.assertIn("FROM lake.session06.daily_settlement_incremental i FULL OUTER JOIN "
                      "lake.gold.mart_daily_settlement f ON f.order_date = i.order_date", sql)
        for part in ("i.order_count = f.order_count AND i.paid = f.paid AND i.refunded = f.refunded "
                     "AND i.net_paid = f.net_paid THEN '같음'", "'증분에 없음'", "'전체에 없음'", "i.built_at"):
            with self.subTest(part=part):
                self.assertIn(part, sql)

    def test_late_change_examples_use_the_fixed_date_and_s06_keys(self):
        order = (ROOT / "labs/session06/sql/late-order.sql").read_text()
        self.assertIn("2026-12-01 03:00:00+00", order)
        self.assertIn("DATE'2026-12-01'", example("소급 정정"))
        text = "\n".join(sql for _, sql in lesson_examples())
        self.assertEqual(text.count("LIKE 's06-%'"), 2)


if __name__ == "__main__":
    unittest.main()
