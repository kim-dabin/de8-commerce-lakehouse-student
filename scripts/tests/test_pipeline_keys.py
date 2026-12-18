"""refresh() builds the same SQL for a one-column key and joins every column of a tuple key, no Spark server."""
import importlib.util
from pathlib import Path
import sys
import types
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
if importlib.util.find_spec("pyhive") is None:
    with patch.dict(sys.modules, {"pyhive": types.SimpleNamespace(hive=None)}):
        from scripts import pipeline
else:
    from scripts import pipeline


class RecordingCursor:
    def __init__(self):
        self.queries = []

    def execute(self, sql):
        self.queries.append(" ".join(sql.split()))


def refresh_sql(models):
    cursor = RecordingCursor()
    with patch.object(pipeline, "MODELS", models):
        pipeline.refresh(cursor)
    return cursor.queries


class KeyTests(unittest.TestCase):
    def test_single_key_sql(self):
        create, view, merge = refresh_sql({"refunds": pipeline.MODELS["refunds"]})
        self.assertIn("PARTITION BY refund_id ORDER BY source_lsn DESC, kafka_offset DESC) rn FROM typed", view)
        self.assertTrue(view.endswith("SELECT * FROM ranked WHERE rn=1 AND refund_id IS NOT NULL"))
        self.assertIn("MERGE INTO lake.silver.refunds t USING incoming_refunds s ON t.refund_id=s.refund_id WHEN MATCHED", merge)

    def test_tuple_key_uses_every_column(self):
        models = {"sections": (("dataset_id", "section_id"),
                               {"dataset_id": "STRING", "section_id": "STRING", "title": "STRING"})}
        create, view, merge = refresh_sql(models)
        self.assertIn("lake.silver.sections (dataset_id STRING, section_id STRING, title STRING, is_deleted BOOLEAN", create)
        self.assertIn("PARTITION BY dataset_id, section_id ORDER BY source_lsn DESC, kafka_offset DESC) rn", view)
        self.assertTrue(view.endswith("WHERE rn=1 AND dataset_id IS NOT NULL AND section_id IS NOT NULL"))
        self.assertIn("s ON t.dataset_id=s.dataset_id AND t.section_id=s.section_id WHEN MATCHED", merge)

    def test_common_models_keep_one_key_column(self):
        for table, (key, fields) in pipeline.MODELS.items():
            with self.subTest(table=table):
                self.assertIsInstance(key, str)
                self.assertIn(key, fields)


if __name__ == "__main__":
    unittest.main()
