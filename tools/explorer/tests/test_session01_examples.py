"""실제 UI의 1회차 SQL을 검사해요. Spark 실행 확인은 별도로 필요해요."""
import json
from pathlib import Path
import re
import unittest

from tools.explorer.app.sql_guard import validate_sql

ROOT = Path(__file__).resolve().parents[3]


def lesson_examples():
    html = (ROOT / "tools/explorer/app/static/index.html").read_text()
    block = html.split("const examples=[", 1)[1].split("\n];", 1)[0]
    return [json.loads(line.strip().rstrip(",")) for line in block.splitlines()
            if line.strip().startswith('["1회차 ·')]


class Session01ExamplesTests(unittest.TestCase):
    def test_names_guard_and_exact_table_scope(self):
        examples = lesson_examples()
        self.assertEqual(len(examples), 9)
        self.assertEqual(len({name for name, _ in examples}), len(examples))
        for name, sql in examples:
            with self.subTest(name=name):
                validate_sql(sql)
                self.assertTrue(sql.startswith("SELECT "))
                self.assertNotRegex(sql, r"(?i)\b(CALL|JOIN|WITH)\b|\.changes|[;{}]")
                sources = re.findall(r"\bFROM\s+([\w.]+)", sql, re.IGNORECASE)
                self.assertTrue(sources)
                for source in sources:
                    self.assertRegex(source, r"^lake\.(bronze\.refunds(\.(snapshots|manifests|files|metadata_log_entries))?|silver\.refunds|gold\.mart_order_settlement)$")

    def test_all_demo_cases_are_referenced(self):
        queries = "\n".join(sql for _, sql in lesson_examples())
        for case in ("s01-demo-c", "s01-demo-u", "s01-demo-d"):
            with self.subTest(case=case):
                self.assertIn(case, queries)


if __name__ == "__main__":
    unittest.main()
