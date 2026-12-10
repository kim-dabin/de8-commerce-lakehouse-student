"""Worksheet SQL stays query-only and in step with the Explorer examples, no services."""
import json
from pathlib import Path
import re
import sys
import unittest

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from tools.explorer.app.sql_guard import validate_sql

WORKSHEET = (ROOT / 'labs/session02/sql/student-worksheet.sql').read_text()


def section(letter):
    body = re.split(r'-- =+\n-- \[([A-E])\][^\n]*\n-- =+\n', WORKSHEET)
    return body[body.index(letter) + 1]


def statements(text):
    sql = re.sub(r'--[^\n]*', '', text)
    return [' '.join(s.split()) for s in sql.split(';') if s.strip()]


class WorksheetTests(unittest.TestCase):
    def test_only_b_and_d_hold_sql(self):
        for letter in 'ACE':
            with self.subTest(section=letter):
                self.assertEqual(statements(section(letter)), [])

    def test_postgres_section_only_reads(self):
        found = statements(section('B'))
        self.assertEqual(len(found), 6)
        for sql in found:
            with self.subTest(sql=sql[:40]):
                self.assertRegex(sql, r'^(SELECT|SHOW) ')
                self.assertNotRegex(sql, r'(?i)\b(insert|update|delete|alter|drop|create|truncate)\b|pg_\w*slot_\w+\(')

    def test_spark_section_passes_the_explorer_guard(self):
        found = statements(section('D'))
        self.assertEqual(len(found), 6)
        for sql in found:
            with self.subTest(sql=sql[:40]):
                validate_sql(sql)
                for source in re.findall(r'\b(?:FROM|JOIN)\s+([\w.]+)', sql):
                    self.assertRegex(source, r'^lake\.bronze\.(orders|payments|refunds)$')

    def test_names_match_the_repository_settings(self):
        source_sql = (ROOT / 'sql/01-source.sql').read_text()
        configure = (ROOT / 'scripts/configure.py').read_text()
        self.assertIn('CREATE PUBLICATION cdc_lab FOR TABLE orders, payments, refunds;', source_sql)
        self.assertIn('"slot.name": "cdc_lab"', configure)
        self.assertIn('"publication.name": "cdc_lab"', configure)
        self.assertEqual(set(re.findall(r"(?:pubname|slot_name) = '(\w+)'", section('B'))), {'cdc_lab'})

    def test_readme_lists_every_session02_explorer_example(self):
        html = (ROOT / 'tools/explorer/app/static/index.html').read_text()
        block = html.split('const examples=[', 1)[1].split('\n];', 1)[0]
        names = [json.loads(line.strip().rstrip(','))[0] for line in block.splitlines()
                 if line.strip().startswith('["2회차 ·')]
        readme = (ROOT / 'labs/session02/README.md').read_text()
        self.assertEqual(set(re.findall(r'`(2회차 · [^`…]+)`', readme)), set(names))


if __name__ == '__main__':
    unittest.main()
