"""실제 UI의 2회차 SQL을 검사해요. Spark 실행 확인은 별도로 필요해요."""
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
            if line.strip().startswith('["2회차 ·')]


class Session02ExamplesTests(unittest.TestCase):
    def test_names_guard_and_bronze_only_scope(self):
        examples = lesson_examples()
        self.assertEqual(len(examples), 9)
        self.assertEqual(len({name for name, _ in examples}), len(examples))
        for name, sql in examples:
            with self.subTest(name=name):
                validate_sql(sql)
                self.assertTrue(sql.startswith("SELECT "))
                self.assertNotRegex(sql, r"(?i)\b(CALL|WITH)\b|\.changes|[;{}]")
                sources = re.findall(r"\b(?:FROM|JOIN)\s+([\w.]+)", sql, re.IGNORECASE)
                self.assertTrue(sources)
                for source in sources:
                    self.assertRegex(source, r"^lake\.bronze\.(orders|payments|refunds)$")

    def test_json_paths_are_debezium_envelope_fields(self):
        paths = set(re.findall(r"'\$\.([\w.]+)'", "\n".join(sql for _, sql in lesson_examples())))
        rows = {"orders": {"order_id"}, "payments": {"payment_id"}, "refunds": {"refund_id", "amount"}}
        allowed = {"op", "before", "after", "ts_ms", "source.lsn", "source.txId", "source.ts_ms", "source.snapshot"}
        allowed |= {f"{part}.{column}" for part in ("before", "after") for columns in rows.values() for column in columns}
        self.assertLessEqual(paths, allowed)
        for needed in ("op", "before", "after", "ts_ms", "source.lsn", "source.ts_ms"):
            self.assertIn(needed, paths)

    def test_kafka_position_columns_are_shown(self):
        queries = "\n".join(sql for _, sql in lesson_examples())
        for column in ("topic", "partition_id", "kafka_offset", "kafka_ts", "ingested_at"):
            with self.subTest(column=column):
                self.assertRegex(queries, rf"\b{column}\b")

    def test_examples_reuse_the_session01_cases(self):
        queries = "\n".join(sql for _, sql in lesson_examples())
        for key in ("s01-demo-d-r1", "s01-demo-d-o1", "s01-demo-d-p1", "s01-demo-%"):
            with self.subTest(key=key):
                self.assertIn(key, queries)


if __name__ == "__main__":
    unittest.main()
