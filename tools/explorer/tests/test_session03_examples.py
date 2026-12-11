"""실제 UI의 3회차 SQL을 검사해요. Spark 실행 확인은 별도로 필요해요."""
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
            if line.strip().startswith('["3회차 ·')]


def queries():
    return "\n".join(sql for _, sql in lesson_examples())


class Session03ExamplesTests(unittest.TestCase):
    def test_names_guard_and_bronze_only_scope(self):
        examples = lesson_examples()
        self.assertEqual(len(examples), 8)
        self.assertEqual(len({name for name, _ in examples}), len(examples))
        for name, sql in examples:
            with self.subTest(name=name):
                validate_sql(sql)
                self.assertTrue(sql.startswith("SELECT "))
                self.assertNotRegex(sql, r"(?i)\b(CALL|WITH)\b|\.changes|VERSION AS OF|[;{}]")
                sources = re.findall(r"\b(?:FROM|JOIN)\s+([\w.]+)", sql, re.IGNORECASE)
                self.assertTrue(sources)
                for source in sources:
                    self.assertRegex(source, r"^lake\.bronze\.(orders|payments|refunds)(\.(snapshots|files|entries))?$")

    def test_commit_visibility_is_checkable(self):
        # Worksheet prediction 1: a row Flink has written is not visible until the commit.
        sql = next(sql for name, sql in lesson_examples() if "commit 전에는 보이지 않음" in name)
        for needed in ("b.ingested_at", "s.committed_at", "b._file", ".entries", "flink.max-committed-checkpoint-id"):
            with self.subTest(needed=needed):
                self.assertIn(needed, sql)

    def test_snapshot_and_file_growth_is_checkable(self):
        # Worksheet prediction 2: how many snapshots and data files a few row changes add.
        text = queries()
        for needed in ("summary['added-records']", "summary['added-data-files']", "summary['total-data-files']",
                       "lake.bronze.refunds.snapshots", "lake.bronze.refunds.files", "record_count"):
            with self.subTest(needed=needed):
                self.assertIn(needed, text)

    def test_latency_segments_use_recorded_times(self):
        text = queries()
        for column in ("source_to_debezium_ms", "debezium_to_kafka_ms", "kafka_to_flink_ms",
                       "flink_to_commit_ms", "source_to_commit_ms"):
            with self.subTest(column=column):
                self.assertIn(column, text)
        paths = set(re.findall(r"'\$\.([\w.]+)'", text))
        self.assertLessEqual(paths, {"op", "ts_ms", "source.ts_ms", "after.refund_id", "before.refund_id"})

    def test_examples_use_the_session01_cases_and_demo_keys(self):
        text = queries()
        for key in ("s01-demo-d-r1", "s01-demo-%", "s03-%"):
            with self.subTest(key=key):
                self.assertIn(key, text)


if __name__ == "__main__":
    unittest.main()
