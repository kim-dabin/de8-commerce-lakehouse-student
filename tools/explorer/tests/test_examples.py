"""실제 UI의 모든 예제 SQL과 화면 표기를 검사해요. Spark 실행 확인은 별도로 필요해요."""
import json
from pathlib import Path
import unittest

from tools.explorer.app.sql_guard import validate_sql

ROOT = Path(__file__).resolve().parents[3]
HTML = ROOT / "tools/explorer/app/static/index.html"


def all_examples():
    block = HTML.read_text().split("const examples=[", 1)[1].split("\n];", 1)[0]
    return [json.loads(line.strip().rstrip(",")) for line in block.splitlines()
            if line.strip().startswith('["')]


class ExamplesTests(unittest.TestCase):
    def test_all_queries_pass_guard_and_names_are_unique(self):
        examples = all_examples()
        self.assertTrue(examples)
        self.assertEqual(len({name for name, _ in examples}), len(examples))
        for name, sql in examples:
            with self.subTest(name=name):
                validate_sql(sql)

    def test_lesson_examples_are_released_sessions_only(self):
        for name, _ in all_examples():
            with self.subTest(name=name):
                if "회차" in name:
                    self.assertTrue(name.startswith(("1회차 · ", "2회차 · ")))

    def test_silo_display_preserves_service_identifiers(self):
        html = HTML.read_text()
        self.assertNotIn("MinIO", html)
        for text in ('id="minio-state">SILO 확인 중', "['minio','SILO']",
                     "$('minio-state').textContent='SILO 확인 실패'"):
            self.assertIn(text, html)


if __name__ == "__main__":
    unittest.main()
