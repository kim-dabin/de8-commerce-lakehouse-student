"""Worksheet SQL stays query-only and the README stays in step with the code and Explorer examples, no services."""
import json
from pathlib import Path
import re
import sys
import unittest

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from tools.explorer.app.sql_guard import validate_sql

WORKSHEET = (ROOT / 'labs/session04/sql/student-worksheet.sql').read_text()
README = (ROOT / 'labs/session04/README.md').read_text()
PIPELINE = ' '.join((ROOT / 'scripts/pipeline.py').read_text().split())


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
        self.assertEqual(len(found), 5)
        for sql in found:
            with self.subTest(sql=sql[:40]):
                validate_sql(sql)
                self.assertTrue(sql.startswith('SELECT '))
                for source in re.findall(r'\b(?:FROM|JOIN)\s+([\w.]+)', sql):
                    self.assertRegex(source, r'^lake\.(bronze|silver)\.refunds(\.snapshots)?$')

    def test_version_order_and_merge_condition_match_the_pipeline(self):
        self.assertIn('ORDER BY source_lsn DESC, kafka_offset DESC) rn FROM typed', PIPELINE)
        self.assertIn('WHEN MATCHED AND (s.source_lsn > t.source_lsn OR (s.source_lsn=t.source_lsn AND s.kafka_offset>t.kafka_offset))',
                      PIPELINE)
        d = ' '.join(statements(section('D')))
        self.assertEqual(len(re.findall(r'ORDER BY source_lsn DESC, kafka_offset DESC\)', d)), 3)
        self.assertIn('s.source_lsn > t.source_lsn OR (s.source_lsn = t.source_lsn AND s.kafka_offset > t.kafka_offset)', d)

    def test_code_reading_names_real_code(self):
        for text in ('MODELS = {', 'CREATE TABLE IF NOT EXISTS lake.silver.{table}', "get_json_object(payload, '$.op')='d'",
                     "COALESCE(CAST(get_json_object(payload,'$.source.lsn') AS BIGINT),-1)", 'WHERE rn=1 AND {pk_present}', 'PARTITION BY {pk} ORDER BY',
                     'MERGE INTO lake.silver.{table} t USING incoming_{table} s ON {on}', 'WHEN NOT MATCHED THEN INSERT',
                     'is_deleted BOOLEAN, source_lsn BIGINT, kafka_offset BIGINT, source_ts_ms BIGINT', '"--silver-only"'):
            with self.subTest(text=text):
                self.assertIn(text, PIPELINE)
        self.assertNotIn('THEN DELETE', PIPELINE)

    def test_only_three_predictions(self):
        self.assertEqual(len(re.findall(r'^-- 답:$', WORKSHEET, re.M)), 3)
        self.assertEqual(re.findall(r'^-- (예측 \d)\.', WORKSHEET, re.M), ['예측 1', '예측 2', '예측 3'])

    def test_readme_lists_every_session04_explorer_example_in_order(self):
        html = (ROOT / 'tools/explorer/app/static/index.html').read_text()
        block = html.split('const examples=[', 1)[1].split('\n];', 1)[0]
        names = [json.loads(line.strip().rstrip(','))[0] for line in block.splitlines()
                 if line.strip().startswith('["4회차 ·')]
        table = README.split('## Explorer `4회차 · …` 예제', 1)[1].split('\n## ', 1)[0]
        self.assertEqual(re.findall(r'^\| \d+ \| `(4회차 · [^`]+)`', table, re.M), names)
        self.assertEqual(set(re.findall(r'`(4회차 · [^`…]+)`', README)), set(names))

    def test_readme_names_the_ssot_layers(self):
        for text in ('Bronze 원천 사실 SSOT', 'Silver 엔티티 상태 SSOT', 'Gold 비즈니스 지표 SSOT'):
            with self.subTest(text=text):
                self.assertIn(text, README)

    def test_readme_relative_links_exist(self):
        for target in re.findall(r'\]\(([^)#:]+)(?:#[^)]*)?\)', README):
            with self.subTest(target=target):
                self.assertTrue((ROOT / 'labs/session04' / target).exists())


if __name__ == '__main__':
    unittest.main()
