"""Worksheet SQL stays query-only and matches the code and the Explorer examples; no services."""
from pathlib import Path
import re
import sys
import unittest

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from tools.explorer.app.sql_guard import validate_sql  # noqa: E402

WORKSHEET = (ROOT / 'labs/session06/sql/student-worksheet.sql').read_text()
README = (ROOT / 'labs/session06/README.md').read_text()


def section(letter):
    body = re.split(r'-- =+\n-- \[([A-E])\][^\n]*\n-- =+\n', WORKSHEET)
    return body[body.index(letter) + 1]


def statements(text):
    sql = re.sub(r'--[^\n]*', '', text)
    return [' '.join(s.split()) for s in sql.split(';') if s.strip()]


class WorksheetTests(unittest.TestCase):
    def test_only_d_holds_sql(self):
        for letter in 'ABCE':
            with self.subTest(section=letter):
                self.assertEqual(statements(section(letter)), [])

    def test_spark_section_passes_the_explorer_guard(self):
        found = statements(section('D'))
        self.assertEqual(len(found), 7)
        for sql in found:
            with self.subTest(sql=sql[:40]):
                validate_sql(sql)
                for source in re.findall(r'\b(?:FROM|JOIN)\s+([\w.]+)', sql):
                    self.assertRegex(source, r'^lake\.(silver|gold|session06)\.\w+(\.snapshots)?$')

    def test_part_one_comes_before_part_two(self):
        d = section('D')
        self.assertEqual(re.findall(r'^-- D-\d\. \((\d)부', d, re.M), ['1', '1', '1', '1', '1', '2', '2'])
        self.assertEqual(re.findall(r'^-- 예측 \d\. \((\d)부\)', WORKSHEET, re.M), ['1', '1', '2'])

    def test_only_three_predictions(self):
        self.assertEqual(len(re.findall(r'^-- 답:$', WORKSHEET, re.M)), 3)

    def test_code_facts_match_the_repository(self):
        self.assertIn("2026-12-01 03:00:00+00", (ROOT / 'labs/session06/sql/late-order.sql').read_text())
        model = (ROOT / 'labs/session06/models/daily_settlement_incremental.sql').read_text()
        self.assertIn("unique_key='order_date'", model)
        self.assertIn("var('lookback_days', 3)", model)
        self.assertIn('select payment_id, order_id, amount, status',
                      (ROOT / 'dbt/models/silver/fct_payment.sql').read_text())

    def test_every_tool_command_in_the_worksheet_is_in_the_readme(self):
        for command in re.findall(r'(\./labs/session06/lab\.sh [^-\n]+?)\s+--', section('C')):
            with self.subTest(command=command):
                self.assertIn(command.strip(), README)


class ReadmeTests(unittest.TestCase):
    def test_sections_follow_the_session_five_order(self):
        headings = re.findall(r'^## (.+)$', README, re.M)
        # 5회차와 같은 순서이고, 1부(소급 정정·증분)와 2부(계약·계보)를 나눠 각각 개념 → Explorer 대조로 둡니다.
        expected = ['수업 형식', '수업 전 준비', '1부 · 개념 — 소급 정정과 증분·재처리', '1부 · Explorer 대조와 예측',
                    '2부 · 개념 — dbt 계약과 계보', '2부 · Explorer 대조와 예측', 'Explorer `6회차 · …` 예제',
                    '내 도메인에 적용', '수업 후 복습', '7회차 예고', '참고 문서']
        self.assertEqual([h for h in headings if h in expected], expected)

    def test_commands_use_the_full_path(self):
        for line in README.splitlines():
            for command in re.findall(r'`(lab\.sh [^`]*)`', line):
                with self.subTest(command=command):
                    self.fail(f'경로 없는 명령: {command}')
        self.assertIn('cd scripts', README)

    def test_readme_names_every_explorer_example(self):
        sys.path.insert(0, str(ROOT / 'tools/explorer/tests'))
        from test_session06_examples import CLASS_ORDER
        for name in CLASS_ORDER:
            with self.subTest(name=name):
                self.assertIn(name, README)

    def test_no_owner_in_dbt_and_no_banned_words(self):
        for word in ('맥미니', 'L0', 'TableRole', 'BO/TO', 'self-study.sh', 'submission.md', 'student-guide.md', '7기',
                     'cdc-lakehouse-study', 'Trino', 'MinIO'):
            with self.subTest(word=word):
                self.assertNotIn(word, README + WORKSHEET)


if __name__ == '__main__':
    unittest.main()
