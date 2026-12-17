"""Worksheet SQL stays query-only and the README stays in step with the code and the Explorer examples, no services."""
import json
from pathlib import Path
import re
import sys
import unittest

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from tools.explorer.app.sql_guard import validate_sql

WORKSHEET = (ROOT / 'labs/session05/sql/student-worksheet.sql').read_text()
README = (ROOT / 'labs/session05/README.md').read_text()


def section(letter):
    body = re.split(r'-- =+\n-- \[([A-E])\][^\n]*\n-- =+\n', WORKSHEET)
    return body[body.index(letter) + 1]


def statements(text):
    sql = re.sub(r'--[^\n]*', '', text)
    return [' '.join(s.split()) for s in sql.split(';') if s.strip()]


def dbt_tests():
    """Generic tests declared in the model yml files, counted from the files."""
    import yaml
    count = 0
    for path in (ROOT / 'dbt/models').rglob('_*__models.yml'):
        for model in yaml.safe_load(path.read_text())['models']:
            for column in model.get('columns', []):
                count += len(column.get('tests', []))
    return count


class WorksheetTests(unittest.TestCase):
    def test_only_d_holds_sql(self):
        for letter in 'ABCE':
            with self.subTest(section=letter):
                self.assertEqual(statements(section(letter)), [])

    def test_spark_section_passes_the_explorer_guard(self):
        found = statements(section('D'))
        self.assertEqual(len(found), 6)
        ctes = {'o', 'p', 'paid', 'refunded', 'e'}
        for sql in found:
            with self.subTest(sql=sql[:40]):
                validate_sql(sql)
                for source in re.findall(r'\b(?:FROM|JOIN)\s+([\w.]+)', sql):
                    if source not in ctes:
                        self.assertRegex(source, r'^lake\.(silver|gold)\.\w+(\.snapshots)?$')

    def test_only_three_predictions(self):
        self.assertEqual(len(re.findall(r'^-- 답:$', WORKSHEET, re.M)), 3)
        self.assertEqual(re.findall(r'^-- (예측 \d)\.', WORKSHEET, re.M), ['예측 1', '예측 2', '예측 3'])
        self.assertNotIn('예측:', WORKSHEET)

    def test_code_facts_match_the_repository(self):
        project = (ROOT / 'dbt/dbt_project.yml').read_text()
        for text in ('+materialized: table', '+file_format: iceberg', '+schema: silver', '+schema: gold'):
            with self.subTest(text=text):
                self.assertIn(text, project)
                self.assertIn(text, WORKSHEET + README)
        profiles = (ROOT / 'dbt/profiles.yml').read_text()
        self.assertIn('host: spark', profiles)
        self.assertIn('port: 10000', profiles)
        self.assertIn("from_utc_timestamp(ordered_at,'Asia/Seoul')", (ROOT / 'dbt/models/silver/dim_order.sql').read_text())
        self.assertIn('"dbt","build"', (ROOT / 'scripts/pipeline.py').read_text().replace(' ', ''))
        self.assertIn('--silver-only', (ROOT / 'scripts/pipeline.py').read_text())

    def test_test_counts_match_the_repository(self):
        singular = sorted(p.name for p in (ROOT / 'dbt/tests').glob('*.sql'))
        self.assertEqual(singular, ['settlement_balance.sql'])
        self.assertEqual(dbt_tests(), 14)
        models = sorted(p.stem for p in (ROOT / 'dbt/models').rglob('*.sql'))
        self.assertEqual(len(models), 5)
        self.assertIn('스키마 테스트 14개와 단일 테스트 1개', WORKSHEET)
        self.assertIn('Silver core 9개, Gold 5개', README)
        self.assertIn('PASS=20', README)

    def test_readme_lists_every_session05_explorer_example_in_order(self):
        html = (ROOT / 'tools/explorer/app/static/index.html').read_text()
        block = html.split('const examples=[', 1)[1].split('\n];', 1)[0]
        names = [json.loads(line.strip().rstrip(','))[0] for line in block.splitlines()
                 if line.strip().startswith('["5회차 ·')]
        table = README.split('## Explorer `5회차 · …` 예제', 1)[1].split('\n## ', 1)[0]
        self.assertEqual(re.findall(r'^\| `(5회차 · [^`]+)` \|', table, re.M), names)
        self.assertLessEqual(set(re.findall(r'`(5회차 · [^`…]+)`', README)), set(names) | set(
            n.rsplit(' · ', 1)[0] for n in names))

    def test_readme_relative_links_exist(self):
        for target in re.findall(r'\]\(([^)#:]+)(?:#[^)]*)?\)', README):
            with self.subTest(target=target):
                self.assertTrue((ROOT / 'labs/session05' / target).exists())

    def test_next_session_is_one_paragraph(self):
        preview = README.split('## 다음 회차 예고', 1)[1].split('\n## ', 1)[0].strip()
        self.assertEqual(len([p for p in preview.split('\n\n') if p.strip()]), 1)


if __name__ == '__main__':
    unittest.main()
