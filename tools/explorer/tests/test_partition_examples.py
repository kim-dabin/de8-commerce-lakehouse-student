"""Check the partition examples and presentation-only maintenance summary."""
import json
from pathlib import Path
import re
import shutil
import subprocess
import unittest

from tools.explorer.app.sql_guard import validate_sql

ROOT = Path(__file__).resolve().parents[3]
HTML = ROOT / "tools/explorer/app/static/index.html"


class PartitionExamplesTests(unittest.TestCase):
    def examples(self):
        block = HTML.read_text().split("const examples=[", 1)[1].split("\n];", 1)[0]
        return [json.loads(line.strip().rstrip(",")) for line in block.splitlines()
                if line.strip().startswith('["')]

    def test_all_queries_pass_guard_and_names_are_unique(self):
        examples = self.examples()
        self.assertEqual(len({name for name, _ in examples}), len(examples))
        for name, sql in examples:
            with self.subTest(name=name):
                validate_sql(sql)

    def test_partition_file_counts_sizes_and_exact_demo_scope(self):
        examples = [(name, sql) for name, sql in self.examples()
                    if name.startswith("7회차 · partition ")]
        self.assertEqual(len(examples), 3)
        seen = set()
        for name, sql in examples:
            with self.subTest(name=name):
                self.assertTrue(sql.startswith("SELECT "))
                self.assertNotRegex(sql, r"(?i)\b(CALL|JOIN|WITH)\b|[;{}]|all_data_files")
                sources = re.findall(r"\bFROM ([\w.]+)", sql)
                self.assertEqual(len(sources), 1)
                self.assertRegex(sources[0], r"^lake\.lesson07\.s07_demo_partition_(grow|compact)_partitioned\.files$")
                seen.add(sources[0])
                for clause in ("count(*) data_files", "sum(file_size_in_bytes) data_bytes",
                               "WHERE content = 0", "GROUP BY partition.event_date"):
                    self.assertIn(clause, sql)
                if "HAVING" not in sql:
                    self.assertTrue(sql.endswith("ORDER BY partition.event_date"))
        self.assertEqual(len(seen), 2)
        target = examples[-1][1]
        self.assertIn("partition_grow_partitioned.files", target)
        self.assertIn("partition.event_date < DATE '2026-01-04'", target)
        self.assertTrue(target.endswith("HAVING count(*) > 2 ORDER BY event_date"))

    def test_existing_session08_checks_and_property_sql_remain_available(self):
        examples = dict(self.examples())
        for title, metadata in (("snapshot 수", "snapshots"),
                                ("메타데이터 이력 수", "metadata_log_entries")):
            sql = examples["8회차 · Bronze " + title]
            for table in ("orders", "payments", "refunds"):
                self.assertIn(f"lake.bronze.{table}.{metadata}", sql)
        self.assertEqual(examples["8회차 · Bronze 테이블 속성"], "SHOW TBLPROPERTIES lake.bronze.orders")

    def test_silo_display_preserves_service_identifiers(self):
        html = HTML.read_text()
        self.assertNotIn("MinIO", html)
        for text in ('id="minio-state">SILO 확인 중', "['minio','SILO']",
                     "$('minio-state').textContent='SILO 확인 실패'"):
            self.assertIn(text, html)

    @unittest.skipUnless(shutil.which("node"), "Node is unavailable for the UI helper check")
    def test_property_summary_includes_missing_values_and_preserves_full_results(self):
        script = HTML.read_text().split("<script>", 1)[1].split("</script>", 1)[0]
        helper = script.split("function maintenanceSummary", 1)[1].split("\nexamples.forEach", 1)[0]
        declarations = script.split("const maintenanceProperties=", 1)[1].split("\nconst propertyExample", 1)[0]
        program = """
const assert=require('assert');
const el=(tag,text)=>({tag,text,children:[],append(...nodes){this.children.push(...nodes);}});
const grid=(target,columns,rows)=>{target.columns=columns;target.rows=rows;};
""" + "const maintenanceProperties=" + declarations + "\nfunction maintenanceSummary" + helper + """
const data={columns:['key','value'],rows:[[maintenanceProperties[2],'10'],['other','x'],[maintenanceProperties[0],'true']]};
const before=JSON.stringify(data),target={prepend(summary){this.summary=summary;}};
maintenanceSummary(target,data);
assert.equal(JSON.stringify(data),before);
const rows=target.summary.children[1].rows;
assert.deepEqual(rows.map(r=>r[0]),maintenanceProperties);
assert.equal(rows[0][1],'true');
assert.ok(rows[1][1].includes('조회 결과에 없어요'));
assert.equal(rows[2][1],'10');
"""
        result = subprocess.run(["node", "-e", program], capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main()
