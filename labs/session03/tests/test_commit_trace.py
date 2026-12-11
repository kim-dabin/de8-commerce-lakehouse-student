"""Latency arithmetic and SQL shape of commit_trace.py, no services."""
from pathlib import Path
import re
import sys
import unittest

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT))
from labs.session03.commit_trace import (NAMESPACE, TRACE_COLUMNS, commits_sql, compact_checkpoint,
                                         match_checkpoint, segments, trace_sql)
from tools.explorer.app.sql_guard import validate_sql


class SegmentTests(unittest.TestCase):
    row = {'source_ts_ms': 1000, 'debezium_ts_ms': 1150, 'kafka_ts_ms': 1180,
           'ingested_at_ms': 1400, 'committed_at_ms': 8400}

    def test_segments_add_up_to_source_to_commit(self):
        result = segments(self.row)
        self.assertEqual(result, {'source_to_debezium_ms': 150, 'debezium_to_kafka_ms': 30,
                                  'kafka_to_flink_ms': 220, 'flink_to_commit_ms': 7000,
                                  'source_to_commit_ms': 7400})
        parts = [result[k] for k in ('source_to_debezium_ms', 'debezium_to_kafka_ms',
                                     'kafka_to_flink_ms', 'flink_to_commit_ms')]
        self.assertEqual(sum(parts), result['source_to_commit_ms'])

    def test_expired_snapshot_leaves_commit_segments_empty(self):
        result = segments({**self.row, 'committed_at_ms': None})
        self.assertIsNone(result['flink_to_commit_ms'])
        self.assertIsNone(result['source_to_commit_ms'])
        self.assertEqual(result['kafka_to_flink_ms'], 220)


class CheckpointTests(unittest.TestCase):
    history = [{'id': 42, 'status': 'COMPLETED', 'trigger_timestamp': 1797000000000,
                'latest_ack_timestamp': 1797000000250, 'external_path': 'file:///x', 'num_subtasks': 7}]

    def test_commit_is_matched_by_checkpoint_id(self):
        found = match_checkpoint(42, self.history)
        self.assertEqual(found['id'], 42)
        self.assertEqual(found['triggered_at'], '2026-12-11T14:40:00.000+00:00')
        self.assertEqual(found['completed_at'], '2026-12-11T14:40:00.250+00:00')
        self.assertIsNone(match_checkpoint(41, self.history))
        self.assertIsNone(match_checkpoint(None, self.history))

    def test_checkpoint_output_is_allowlisted(self):
        self.assertNotIn('external_path', compact_checkpoint(self.history[0]))


class SqlTests(unittest.TestCase):
    def test_trace_sql_reads_bronze_and_its_metadata_only(self):
        sql = trace_sql('s01-demo-d')
        validate_sql(sql)
        self.assertEqual(sql.count(' UNION ALL '), 2)
        for source in re.findall(r'\b(?:FROM|JOIN)\s+([\w.]+)', sql):
            self.assertRegex(source, r'^lake\.bronze\.(orders|payments|refunds)(\.(entries|snapshots))?$')
        for key in ("'s01-demo-d-o1'", "'s01-demo-d-p1'", "'s01-demo-d-r1'"):
            self.assertIn(key, sql)
        aliases = re.findall(r'\bAS (?!BIGINT\b)(\w+)', sql.split(' UNION ALL ')[0])
        self.assertEqual(tuple(aliases), TRACE_COLUMNS)

    def test_commits_sql_is_a_bounded_select(self):
        sql = commits_sql('refunds', 10)
        validate_sql(sql)
        self.assertIn('FROM lake.bronze.refunds.snapshots', sql)
        self.assertTrue(sql.rstrip().endswith('LIMIT 10'))

    def test_namespace_pattern_blocks_sql_literals(self):
        for good in ('s01-demo-d', 's03-20261213-110512', 's03-my-run-1'):
            self.assertRegex(good, f'^{NAMESPACE}$')
        for bad in ("s03-x'or'1", 's02-demo-d', 's03-AB', 's03-a', 's03-a b c'):
            self.assertNotRegex(bad, f'^{NAMESPACE}$')


if __name__ == '__main__':
    unittest.main()
