"""실제 UI의 4회차 SQL을 검사해요. Spark 실행 확인은 별도로 필요해요."""
import json
from pathlib import Path
import re
import unittest

from tools.explorer.app.sql_guard import validate_sql

ROOT = Path(__file__).resolve().parents[3]
PIPELINE = (ROOT / "scripts/pipeline.py").read_text()

# 수업 실행 순서예요. Explorer 목록도 이 순서여야 해요.
SESSION04_ORDER = [
    "4회차 · Bronze 이력과 Silver 현재 상태 · 테이블별 행 수와 키 수",
    "4회차 · 철회 사례 한 키 · Bronze 버전 셋과 Silver 한 행",
    "4회차 · 키별 최신 버전 고르기 · LSN 다음 offset",
    "4회차 · 재전달 가상 입력 · offset 순서와 LSN 순서",
    "4회차 · MERGE 미리보기 · 키별 insert·update·unchanged",
    "4회차 · Silver 점검 · 키당 한 행과 다음 MERGE가 바꿀 키",
    "4회차 · Silver MERGE commit 이력 · 다시 돌려도 행은 그대로",
    "4회차 · demo.sh 사례 · s04- 키의 버전과 Silver 행",
]


def lesson_examples():
    html = (ROOT / "tools/explorer/app/static/index.html").read_text()
    block = html.split("const examples=[", 1)[1].split("\n];", 1)[0]
    return [json.loads(line.strip().rstrip(",")) for line in block.splitlines()
            if line.strip().startswith('["4회차 ·')]


def queries():
    return "\n".join(sql for _, sql in lesson_examples())


def example(part):
    return next(sql for name, sql in lesson_examples() if part in name)


class Session04ExamplesTests(unittest.TestCase):
    def test_names_follow_class_order(self):
        self.assertEqual([name for name, _ in lesson_examples()], SESSION04_ORDER)

    def test_guard_and_read_only_scope(self):
        for name, sql in lesson_examples():
            with self.subTest(name=name):
                validate_sql(sql)
                self.assertTrue(sql.startswith("SELECT "))
                self.assertNotRegex(sql, r"(?i)\b(CALL|WITH)\b|\.changes|VERSION AS OF|[;{}]")
                sources = [s for s in re.findall(r"\b(?:FROM|JOIN)\s+([\w.]+)", sql, re.IGNORECASE)
                           if s != "VALUES"]
                for source in sources:
                    self.assertRegex(source, r"^lake\.(bronze|silver)\.(orders|payments|refunds)(\.snapshots)?$")

    def test_version_order_is_the_pipeline_order(self):
        self.assertIn("ORDER BY source_lsn DESC, kafka_offset DESC) rn FROM typed", PIPELINE)
        for name, sql in lesson_examples():
            orders = re.findall(r"OVER \((?:PARTITION BY \w+ )?ORDER BY ([^)]*)\)", sql)
            with self.subTest(name=name):
                for order in orders:
                    self.assertIn(order, ("source_lsn DESC, kafka_offset DESC", "kafka_offset DESC"))
        self.assertIn("COALESCE(CAST(get_json_object(payload,'$.source.lsn') AS BIGINT), -1) source_lsn",
                      example("MERGE 미리보기"))
        self.assertIn("WHEN get_json_object(payload,'$.op') = 'd' THEN get_json_object(payload,'$.before')",
                      example("MERGE 미리보기"))

    def test_merge_preview_uses_the_pipeline_condition(self):
        self.assertIn("WHEN MATCHED AND (s.source_lsn > t.source_lsn OR (s.source_lsn=t.source_lsn AND s.kafka_offset>t.kafka_offset))",
                      PIPELINE)
        newer = "s.source_lsn > t.source_lsn OR (s.source_lsn = t.source_lsn AND s.kafka_offset > t.kafka_offset)"
        self.assertIn(newer, example("MERGE 미리보기"))
        self.assertEqual(example("Silver 점검").count(newer), 3)
        for needed in ("'insert'", "'update'", "'unchanged'", "s.rn = 1 AND s.refund_id IS NOT NULL"):
            with self.subTest(needed=needed):
                self.assertIn(needed, example("MERGE 미리보기"))

    def test_replay_example_is_labelled_as_made_up_input(self):
        sql = example("재전달 가상 입력")
        self.assertIn("FROM VALUES", sql)
        self.assertNotIn("lake.", sql)
        self.assertIn("rank_lsn_then_offset", sql)
        self.assertIn("rank_offset_only", sql)

    def test_snapshot_history_shows_rewrites(self):
        sql = example("commit 이력")
        for needed in ("summary['added-records']", "summary['deleted-records']", "summary['deleted-data-files']",
                       "lake.silver.orders.snapshots", "lake.silver.payments.snapshots", "lake.silver.refunds.snapshots"):
            with self.subTest(needed=needed):
                self.assertIn(needed, sql)

    def test_examples_use_the_session01_case_and_demo_keys(self):
        text = queries()
        for key in ("'s01-demo-d-r1'", "'s04-%'"):
            with self.subTest(key=key):
                self.assertIn(key, text)


if __name__ == "__main__":
    unittest.main()
