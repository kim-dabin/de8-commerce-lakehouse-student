"""The review tools must stay read-only; checked from the files, no services."""
from pathlib import Path
import re
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[3]
LAB = ROOT / 'labs/session02'
sys.path.insert(0, str(ROOT))
from labs.session02.capture import SAFE_CONFIG, matches, safe_config


class ReadOnlyTests(unittest.TestCase):
    def test_source_config_sql_only_reads(self):
        sql = re.sub(r'(--|\\echo)[^\n]*', '', (LAB / 'sql/source-config.sql').read_text())
        statements = [s.strip() for s in sql.split(';') if s.strip()]
        self.assertEqual(statements[0], 'SET default_transaction_read_only = on')
        for statement in statements[1:]:
            with self.subTest(statement=statement[:40]):
                self.assertTrue(statement.startswith('SELECT '))
                self.assertNotRegex(statement, r'(?i)\b(insert|update|delete|alter|drop|create|truncate|'
                                               r'pg_replication_slot_advance|pg_drop_replication_slot|'
                                               r'pg_logical_slot_get_changes|pg_logical_slot_peek_changes)\b')

    def test_lab_sh_delegates_only_read_actions(self):
        text = (LAB / 'lab.sh').read_text()
        delegated = re.search(r'\n  ([a-z|-]+)\)\n    exec \./labs/session01/lab\.sh', text)[1].split('|')
        self.assertEqual(delegated, ['source-rows', 'kafka', 'bronze'])
        for word in ('payment', 'refund', 'correction', 'delete', 'refresh', 'restart', 'bootstrap', 'stop.sh'):
            self.assertNotIn(word, text.replace('offset commit, restart or reset', ''))

    def test_lab_sh_rejects_unknown_input_before_docker(self):
        for args in (['bad-namespace', 'kafka'], ['s01-demo-d', 'delete'], ['s01-demo-d']):
            with self.subTest(args=args):
                run = subprocess.run([str(LAB / 'lab.sh'), *args], capture_output=True, text=True)
                self.assertEqual(run.returncode, 2 if len(args) == 2 else 1)
                self.assertIn('Usage: lab.sh', run.stderr)

    def test_capture_uses_no_writes(self):
        text = (LAB / 'capture.py').read_text()
        self.assertNotRegex(text, r'requests\.(put|post|delete|patch)|\.commit\(|KafkaProducer|\.send\(')
        self.assertIn('group_id=None, enable_auto_commit=False', text)

    def test_connector_output_is_allowlisted(self):
        config = {'database.password': 'secret', 'database.user': 'source', 'slot.name': 'cdc_lab',
                  'publication.name': 'cdc_lab', 'unknown.setting': 'x'}
        self.assertEqual(safe_config(config), {'slot.name': 'cdc_lab', 'publication.name': 'cdc_lab'})
        self.assertFalse([key for key in SAFE_CONFIG if 'password' in key or key.startswith('database.')])

    def test_allowlist_keys_exist_in_the_registered_config(self):
        configure = (ROOT / 'scripts/configure.py').read_text()
        for key in SAFE_CONFIG:
            with self.subTest(key=key):
                self.assertIn(f'"{key}"', configure)

    def test_record_filter_uses_key_then_envelope(self):
        rid = 's01-demo-d-r1'
        self.assertTrue(matches(b'{"refund_id":"s01-demo-d-r1"}', None, rid))
        self.assertTrue(matches(None, b'{"op":"d","before":{"refund_id":"s01-demo-d-r1"},"after":null}', rid))
        self.assertFalse(matches(b'{"refund_id":"other"}', b'{broken', rid))
        self.assertFalse(matches(b'\xff', None, rid))


if __name__ == '__main__':
    unittest.main()
