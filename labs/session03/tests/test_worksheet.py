"""Worksheet SQL stays query-only and the README stays in step with the Explorer examples, no services."""
import json
from pathlib import Path
import re
import sys
import unittest

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from tools.explorer.app.sql_guard import validate_sql

WORKSHEET = (ROOT / 'labs/session03/sql/student-worksheet.sql').read_text()
README = (ROOT / 'labs/session03/README.md').read_text()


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
                for source in re.findall(r'\b(?:FROM|JOIN)\s+([\w.]+)', sql):
                    self.assertRegex(source, r'^lake\.bronze\.refunds(\.(snapshots|files|entries))?$')

    def test_only_three_predictions(self):
        self.assertEqual(len(re.findall(r'^-- 답:$', WORKSHEET, re.M)), 3)
        self.assertEqual(re.findall(r'^-- (예측 \d)\.', WORKSHEET, re.M), ['예측 1', '예측 2', '예측 3'])
        self.assertNotIn('예측:', WORKSHEET)

    def test_settings_match_the_repository(self):
        template = (ROOT / 'flink/ingest.sql.template').read_text()
        compose = (ROOT / 'compose.yaml').read_text()
        for text in ("'format'='raw'", 'WHERE payload IS NOT NULL', "'execution.checkpointing.mode' = 'EXACTLY_ONCE'",
                     "'scan.startup.mode'='group-offsets'", "'flink.max-continuous-empty-commits'='360'",
                     "'topic-pattern'='cdc.public.(orders|payments|refunds)'"):
            with self.subTest(text=text):
                self.assertIn(text, template)
        self.assertIn('CHECKPOINT_INTERVAL:-10s', compose)
        self.assertIn('RETAIN_ON_CANCELLATION', compose)
        self.assertIn('restart-strategy.fixed-delay.attempts: 10', compose)

    def test_readme_lists_every_session03_explorer_example(self):
        html = (ROOT / 'tools/explorer/app/static/index.html').read_text()
        block = html.split('const examples=[', 1)[1].split('\n];', 1)[0]
        names = [json.loads(line.strip().rstrip(','))[0] for line in block.splitlines()
                 if line.strip().startswith('["3회차 ·')]
        self.assertEqual(set(re.findall(r'`(3회차 · [^`…]+)`', README)), set(names))

    def test_readme_relative_links_exist(self):
        for target in re.findall(r'\]\(([^)#:]+)(?:#[^)]*)?\)', README):
            with self.subTest(target=target):
                self.assertTrue((ROOT / 'labs/session03' / target).exists())


if __name__ == '__main__':
    unittest.main()
