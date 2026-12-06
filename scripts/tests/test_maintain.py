"""Check maintenance boundaries and failure reporting without a Spark server."""
import contextlib
import importlib.util
import io
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import types
import unittest
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
if importlib.util.find_spec("pyhive") is None:
    with patch.dict(sys.modules, {"pyhive": types.SimpleNamespace(hive=None)}):
        from scripts import maintain
else:
    from scripts import maintain


class FakeCursor:
    """Return fixed catalog and procedure responses; reject unexpected SQL."""
    def __init__(self):
        self.queries = []
        self.rows, self.description = [], None
        self.namespaces = ("bronze", "silver", "gold", "lesson04", "lesson06", "lesson07", "lesson08")
        self.tables = {
            "bronze": [("bronze", name, False) for name in ("orders", "payments", "refunds", "cdc_events")],
            "silver": [("silver", "orders", False)],
            "gold": [("gold", "mart_order_settlement", False)],
        }
        self.props = {}
        self.row_reads = {}
        self.row_delta = 0
        self.snapshot_delta = 0
        self.snapshot_reads = {}
        self.version_reads = {}
        self.version_delta = 0
        self.version_error = None
        self.empty_snapshot = False
        self.fail_on = None
        self.orphans = [("s3://warehouse/example/old.metadata.json",), ("s3://warehouse/example/old.avro",)]
        self.cutoff = "2026-12-01 17:00:00.123456"
        self.closed = False

    def execute(self, sql):
        self.queries.append(sql)
        self.rows, self.description = [], None
        if self.fail_on and self.fail_on in sql:
            raise RuntimeError("프로시저를 일부러 실패시켰어요.")
        if sql == "SHOW NAMESPACES IN lake":
            self.rows = [(namespace,) for namespace in self.namespaces]
        elif sql.startswith("SHOW TABLES IN lake."):
            self.rows = self.tables.get(sql.rsplit(".", 1)[1], [])
        elif sql.startswith("DESCRIBE TABLE EXTENDED "):
            provider = "parquet" if sql.endswith("external_file") else "iceberg"
            self.rows = [("# Detailed Table Information", "", ""), ("Provider", provider, "")]
        elif sql.startswith("SHOW TBLPROPERTIES "):
            self.rows = list(self.props.get(sql.removeprefix("SHOW TBLPROPERTIES "), {}).items())
        elif sql.startswith("ALTER TABLE "):
            table = sql.split()[2]
            self.props.setdefault(table, {}).update(re.findall(r"'([^']+)'='([^']+)'", sql))
        elif sql.startswith("SELECT snapshot_id FROM "):
            table = sql.split(" FROM ")[1].split(".snapshots")[0]
            self.snapshot_reads[table] = self.snapshot_reads.get(table, 0) + 1
            snapshot_id = 100 + (self.snapshot_delta if self.snapshot_reads[table] > 1 else 0)
            self.rows = [] if self.empty_snapshot else [(snapshot_id,)]
        elif " VERSION AS OF " in sql:
            table = sql.split(" FROM ")[1].split(" VERSION AS OF ")[0]
            self.version_reads[table] = self.version_reads.get(table, 0) + 1
            if self.version_reads[table] > 1 and self.version_error:
                raise RuntimeError(self.version_error)
            value = 3 + (self.version_delta if self.version_reads[table] > 1 else 0)
            self.rows = [(value,)]
        elif sql.startswith("SELECT count(*) FROM "):
            table = sql.removeprefix("SELECT count(*) FROM ")
            if table.endswith(".snapshots"):
                value = 8
            elif table.endswith(".metadata_log_entries"):
                value = 12
            else:
                self.row_reads[table] = self.row_reads.get(table, 0) + 1
                value = 0 if self.empty_snapshot else 3 + (
                    self.row_delta if self.snapshot_reads.get(table, 0) > 1 else 0)
            self.rows = [(value,)]
        elif sql.startswith("SELECT CAST(current_timestamp() - INTERVAL "):
            self.rows = [(self.cutoff, "Asia/Seoul")]
        elif sql.startswith("CALL lake.system.expire_snapshots("):
            self.description = [("deleted_data_files_count",), ("deleted_manifest_files_count",)]
            self.rows = [(2, 4)]
        elif sql.startswith("CALL lake.system.remove_orphan_files("):
            self.description = [("orphan_file_location",)]
            self.rows = list(self.orphans)
        else:
            raise AssertionError(f"예상하지 않은 SQL이에요: {sql}")

    def fetchall(self):
        if self.queries[-1].startswith("ALTER "):
            raise AssertionError("DDL에서 결과 행을 읽으면 안 돼요.")
        return self.rows

    def close(self):
        self.closed = True


class MaintenanceTests(unittest.TestCase):
    def run_maintenance(self, action="status", cursor=None, **kwargs):
        cursor = cursor or FakeCursor()
        with contextlib.redirect_stdout(io.StringIO()):
            result = maintain.Maintenance(cursor, action, **kwargs).execute()
        return cursor, result

    def calls(self, cursor, step):
        return [sql for sql in cursor.queries if sql.startswith(f"CALL lake.system.{step}(")]

    def alters(self, cursor):
        return [sql for sql in cursor.queries if sql.startswith("ALTER TABLE ")]

    def test_namespace_allowlist_and_provider_filter_apply_to_every_step(self):
        cursor = FakeCursor()
        cursor.tables["bronze"] += [("bronze", "shared_extra", False), ("lesson06", "protected", False),
                                    ("bronze", "temporary", True), ("bronze", "external_file", False)]
        _, result = self.run_maintenance("all", cursor, apply=True)
        self.assertEqual(maintain.NAMESPACES, ("bronze", "silver", "gold"))
        self.assertEqual(result["status"], "passed")
        self.assertEqual(set(result["tables"]), {"lake.bronze.orders", "lake.bronze.payments",
                         "lake.bronze.refunds", "lake.bronze.shared_extra", "lake.silver.orders",
                         "lake.gold.mart_order_settlement"})
        self.assertEqual([sql for sql in cursor.queries if sql.startswith("SHOW TABLES")],
                         [f"SHOW TABLES IN lake.{namespace}" for namespace in maintain.NAMESPACES])
        for forbidden in ("lesson04", "lesson06", "lesson07", "lesson08", "temporary", "cdc_events"):
            self.assertFalse(any(forbidden in sql for sql in cursor.queries), forbidden)
        self.assertEqual(result["skipped"], [{"table": "lake.bronze.external_file", "reason": "Iceberg 테이블이 아니에요."}])
        self.assertTrue(result["legacy_cdc_events"])
        self.assertFalse(any("external_file" in record["sql"] for record in result["operations"]))

    def test_table_guard_rejects_experiments_and_legacy(self):
        for namespace, name in (("lesson04", "orders"), ("lesson06", "orders"), ("lesson07", "orders"),
                                ("bronze.nested", "orders"), ("bronze", "cdc_events")):
            with self.subTest(namespace=namespace, name=name), self.assertRaises(ValueError):
                maintain.Table(namespace, name)

    def test_missing_namespaces_are_not_created(self):
        cursor = FakeCursor()
        cursor.namespaces = ("lesson06",)
        _, result = self.run_maintenance("all", cursor, apply=True)
        self.assertEqual(result["status"], "passed")
        self.assertEqual(result["tables"], [])
        self.assertFalse(any(sql.startswith(("CREATE", "SHOW TABLES", "CALL", "ALTER")) for sql in cursor.queries))

    def test_no_apply_never_sends_mutating_sql(self):
        for action in maintain.ACTIONS:
            with self.subTest(action=action):
                cursor, result = self.run_maintenance(action)
                self.assertEqual(result["status"], "passed")
                self.assertFalse(any("VERSION AS OF" in sql for sql in cursor.queries))
                self.assertEqual(result["verification"], [])
                self.assertFalse(self.alters(cursor))
                self.assertFalse(self.calls(cursor, "expire_snapshots"))
                self.assertTrue(all("dry_run => true" in sql for sql in self.calls(cursor, "remove_orphan_files")))
                self.assertTrue(all(sql.startswith(("SHOW ", "DESCRIBE ", "SELECT ")) or
                                    (sql.startswith("CALL lake.system.remove_orphan_files") and "dry_run => true" in sql)
                                    for sql in cursor.queries))
                if action in ("props", "expire", "all"):
                    self.assertTrue(any(op["status"] == "planned" for op in result["operations"]))

    def test_status_stays_read_only_even_with_apply(self):
        cursor, result = self.run_maintenance("status", apply=True)
        self.assertFalse(result["operations"])
        self.assertFalse(any("VERSION AS OF" in sql for sql in cursor.queries))
        self.assertEqual(result["verification"], [])
        self.assertFalse(any(sql.startswith(("CALL ", "ALTER ", "SET ", "RESET ")) for sql in cursor.queries))
        self.assertEqual(result["before"], result["after"])
        values = result["before"]["lake.bronze.orders"]
        self.assertEqual((values["rows"], values["snapshots"], values["metadata_log"]), (3, 8, 12))
        self.assertEqual(set(values["missing_properties"]), set(maintain.BRONZE_PROPERTIES))
        self.assertTrue(all(value is None for value in values["properties"].values()))
        self.assertFalse(any("all_data_files" in sql or "all_manifests" in sql for sql in cursor.queries))

    def test_props_policy_and_idempotence(self):
        cursor, result = self.run_maintenance("props", apply=True)
        self.assertEqual(len(self.alters(cursor)), 5)
        for table in result["tables"]:
            expected = maintain.BRONZE_PROPERTIES if table.startswith("lake.bronze.") else maintain.METADATA_PROPERTIES
            self.assertEqual(cursor.props[table], expected)
            self.assertEqual(result["after"][table]["missing_properties"], [])
        cursor.queries.clear()
        _, again = self.run_maintenance("props", cursor, apply=True)
        self.assertEqual(again["status"], "passed")
        self.assertFalse(self.alters(cursor))

    def test_props_only_changes_missing_or_different_values(self):
        cursor = FakeCursor()
        cursor.props["lake.bronze.orders"] = {**maintain.BRONZE_PROPERTIES,
                                             "write.metadata.previous-versions-max": "100", "custom": "keep"}
        _, result = self.run_maintenance("props", cursor, apply=True)
        sql = next(sql for sql in self.alters(cursor) if "lake.bronze.orders " in sql)
        self.assertEqual(sql, "ALTER TABLE lake.bronze.orders SET TBLPROPERTIES ('write.metadata.previous-versions-max'='20')")
        before = result["before"]["lake.bronze.orders"]
        self.assertEqual(before["missing_properties"], [])
        self.assertEqual(before["mismatched_properties"], ["write.metadata.previous-versions-max"])
        self.assertEqual(cursor.props["lake.bronze.orders"]["custom"], "keep")

    def test_property_values_match_each_bronze_template_definition(self):
        template = (ROOT / "flink/ingest.sql.template").read_text()
        tables = re.findall(r"CREATE TABLE IF NOT EXISTS lake\.bronze\.(\w+)\s*\(.*?\) WITH \((.*?)\);", template, re.S)
        self.assertEqual({name for name, _ in tables}, set(maintain.BRONZE_TABLES))
        for name, body in tables:
            with self.subTest(table=name):
                properties = dict(re.findall(r"'([^']+)'\s*=\s*'([^']+)'", body))
                self.assertEqual({key: properties.get(key) for key in maintain.BRONZE_PROPERTIES}, maintain.BRONZE_PROPERTIES)
        self.assertEqual(maintain.METADATA_PROPERTIES,
                         {key: value for key, value in maintain.BRONZE_PROPERTIES.items() if key.startswith("write.metadata.")})

    def test_invalid_retention_is_rejected_before_queries(self):
        cursor = FakeCursor()
        for value in (23, 0, -1, True, 24.5):
            with self.subTest(hours=value), self.assertRaisesRegex(ValueError, "24"):
                maintain.Maintenance(cursor, "orphans", older_than_hours=value)
        for value in (0, -1, True, 1.5):
            with self.subTest(retain=value), self.assertRaises(ValueError):
                maintain.Maintenance(cursor, "expire", retain_last=value)
        self.assertEqual(cursor.queries, [])

    def test_orphan_dry_run_and_apply_use_prefix_listing_and_identical_cutoff(self):
        cursor, result = self.run_maintenance("orphans", apply=True)
        calls = self.calls(cursor, "remove_orphan_files")
        self.assertEqual(len(calls), len(result["tables"]) * 2)
        for preview, deletion in zip(calls[::2], calls[1::2]):
            self.assertIn("prefix_listing => true, dry_run => true)", preview)
            self.assertEqual(preview.replace("dry_run => true", "dry_run => false"), deletion)
            self.assertIn(f"older_than => TIMESTAMP '{cursor.cutoff}'", preview)
        self.assertEqual([op["count"] for op in result["operations"]], [2] * len(calls))
        self.assertNotIn("s3://", json.dumps(result))

    def test_empty_orphan_candidates_are_recorded_as_zero(self):
        cursor = FakeCursor()
        cursor.orphans = []
        _, result = self.run_maintenance("orphans", cursor)
        self.assertTrue(all(op["count"] == 0 and op["dry_run"] for op in result["operations"]))

    def test_all_orders_steps_and_records_procedure_results(self):
        cursor, result = self.run_maintenance("all", apply=True)
        steps = [op["step"] for op in result["operations"]]
        self.assertEqual(steps, ["props"] * 5 + ["expire"] * 5 + ["orphans"] * 10)
        for sql in self.calls(cursor, "expire_snapshots"):
            self.assertIn("retain_last => 5", sql)
            self.assertIn(f"older_than => TIMESTAMP '{cursor.cutoff}'", sql)
            self.assertNotIn("table => 'lake.", sql)
        expired = next(op for op in result["operations"] if op["step"] == "expire")
        self.assertEqual(expired["results"], [{"deleted_data_files_count": 2, "deleted_manifest_files_count": 4}])

    def test_custom_retention_uses_server_session_clock_without_setting_config(self):
        cursor, result = self.run_maintenance("all", apply=True, older_than_hours=48, retain_last=9)
        self.assertIn("SELECT CAST(current_timestamp() - INTERVAL 48 HOURS AS STRING), current_timezone()", cursor.queries)
        self.assertEqual(result["cutoff_timezone"], "Asia/Seoul")
        self.assertTrue(all("retain_last => 9" in sql for sql in self.calls(cursor, "expire_snapshots")))
        self.assertFalse(any(sql.startswith(("SET ", "RESET ")) or "spark.testing" in sql for sql in cursor.queries))

    def test_pinned_snapshot_passes_despite_current_row_count_changes(self):
        for delta in (-1, 1):
            with self.subTest(delta=delta):
                cursor = FakeCursor()
                cursor.row_delta, cursor.snapshot_delta = delta, 1
                _, result = self.run_maintenance("all", cursor, apply=True)
                self.assertEqual(result["status"], "passed")
                self.assertEqual(result["errors"], [])
                self.assertEqual(len(result["row_count_changes"]), 5)
                self.assertEqual(len(result["concurrent_writes"]), 5)
                self.assertTrue(all(item["status"] == "passed" for item in result["verification"]))
                for table in result["tables"]:
                    sql = f"SELECT count(*) FROM {table} VERSION AS OF 100"
                    self.assertEqual(cursor.queries.count(sql), 2)
                    self.assertLess(cursor.queries.index(sql), next(
                        i for i, statement in enumerate(cursor.queries) if statement.startswith("ALTER ")))
                change = result["concurrent_writes"][0]
                self.assertEqual((change["before"], change["after"]), (3, 3 + delta))
                self.assertEqual((change["before_snapshot_id"], change["after_snapshot_id"]), (100, 101))

    def test_new_snapshot_is_reported_even_with_same_row_count(self):
        cursor = FakeCursor()
        cursor.snapshot_delta = 1
        _, result = self.run_maintenance("all", cursor, apply=True)
        self.assertEqual(result["status"], "passed")
        self.assertEqual(len(result["concurrent_writes"]), 5)
        self.assertEqual(result["row_count_changes"], [])

    def test_pinned_snapshot_row_count_mismatch_fails(self):
        cursor = FakeCursor()
        cursor.version_delta = -1
        _, result = self.run_maintenance("all", cursor, apply=True)
        self.assertEqual(result["status"], "failed")
        self.assertTrue(all(item["status"] == "failed" and item["after_rows"] == 2
                            for item in result["verification"]))
        self.assertIn("snapshot 100의 행 수", result["errors"][0])

    def test_empty_snapshot_is_recorded_and_skipped(self):
        cursor = FakeCursor()
        cursor.empty_snapshot = True
        _, result = self.run_maintenance("all", cursor, apply=True)
        self.assertEqual(result["status"], "passed")
        self.assertTrue(all(values["snapshot_id"] is None for values in result["before"].values()))
        self.assertTrue(all(item["status"] == "skipped" and item["reason"] == "snapshot 없음"
                            for item in result["verification"]))
        self.assertFalse(any("VERSION AS OF" in sql for sql in cursor.queries))

    def test_unrelated_version_query_error_is_failure(self):
        for message in ("Permission denied", "Connection reset", "FileNotFoundException: data.parquet",
                        "Cannot find snapshot with ID 1000"):
            with self.subTest(message=message):
                cursor = FakeCursor()
                cursor.version_error = message
                _, result = self.run_maintenance("all", cursor, apply=True)
                self.assertEqual(result["status"], "failed")
                self.assertTrue(all(item["error"] == message and item["status"] == "failed"
                                    for item in result["verification"]))

    def test_failed_orphan_preview_never_deletes_and_keeps_after_measurements(self):
        cursor = FakeCursor()
        cursor.fail_on = "dry_run => true"
        _, result = self.run_maintenance("all", cursor, apply=True)
        self.assertEqual(result["status"], "failed")
        self.assertFalse(any("dry_run => false" in sql for sql in cursor.queries))
        self.assertEqual(len(self.calls(cursor, "remove_orphan_files")), 1)
        self.assertEqual(result["operations"][-1]["status"], "failed")
        for table, before in result["before"].items():
            self.assertEqual({key: before[key] for key in ("rows", "snapshots", "metadata_log")},
                             {key: result["after"][table][key] for key in ("rows", "snapshots", "metadata_log")})

    def test_expiration_failure_stops_before_orphan_cleanup(self):
        cursor = FakeCursor()
        cursor.fail_on = "CALL lake.system.expire_snapshots"
        _, result = self.run_maintenance("all", cursor, apply=True)
        self.assertEqual(result["status"], "failed")
        self.assertFalse(self.calls(cursor, "remove_orphan_files"))
        self.assertEqual(set(result["before"]), set(result["after"]))

    def test_literal_escapes_quotes_and_backslashes_for_spark(self):
        self.assertEqual(maintain.literal("a'b"), r"'a\'b'")
        self.assertEqual(maintain.literal(r"a\b"), r"'a\\b'")
        self.assertEqual(maintain.literal("a\\'b"), r"'a\\\'b'")

    def test_identifier_quoting_keeps_catalog_names_inside_one_identifier(self):
        table = maintain.Table("gold", "a.b`c")
        self.assertEqual(table.sql, "lake.gold.`a.b``c`")
        self.assertEqual(table.target, "gold.`a.b``c`")


class EntryPointTests(unittest.TestCase):
    def invoke(self, args, cursor=None, connection_error=None):
        cursor = cursor or FakeCursor()
        connection = MagicMock()
        connection.__enter__.return_value.cursor.return_value = cursor
        with tempfile.TemporaryDirectory() as tmp, patch.object(maintain, "ROOT", Path(tmp)), \
                patch.object(maintain, "connect", return_value=connection, side_effect=connection_error) as connect, \
                contextlib.redirect_stdout(io.StringIO()) as output:
            code = maintain.main(args)
            files = list((Path(tmp) / "artifacts/runs").glob("maintenance-*.json"))
            self.assertEqual(len(files), 1)
            self.assertRegex(files[0].name, r"^maintenance-\d{8}T\d{12}Z\.json$")
            result = json.loads(files[0].read_text())
        return code, result, output.getvalue(), cursor, connect

    def test_default_status_outputs_table_and_json_and_saves_utc_artifact(self):
        code, result, output, cursor, _ = self.invoke([])
        self.assertEqual(code, 0)
        self.assertEqual(result["action"], "status")
        self.assertFalse(result["apply"])
        self.assertTrue(result["started_at"].endswith("+00:00"))
        self.assertTrue(result["finished_at"].endswith("+00:00"))
        self.assertEqual(output.count("현재 상태: 테이블 | 행 수"), 1)
        self.assertNotIn("실행 전: 테이블", output)
        self.assertNotIn("실행 후: 테이블", output)
        self.assertIn("lake.bronze.cdc_events가 남아 있어요", output)
        printed = next(json.loads(line) for line in output.splitlines() if line.startswith("{"))
        self.assertEqual(printed, result)
        self.assertTrue(cursor.closed)

    def test_only_apply_actions_print_before_and_after_tables(self):
        for args in (["status", "--apply"], ["props"], ["expire"], ["orphans"], ["all"],
                     ["props", "--apply"], ["expire", "--apply"],
                     ["orphans", "--apply"], ["all", "--apply"]):
            with self.subTest(args=args):
                code, result, output, _, _ = self.invoke(args)
                self.assertEqual(code, 0)
                applies = result["apply"] and result["action"] != "status"
                self.assertEqual(output.count("실행 전: 테이블 | 행 수"), int(applies))
                self.assertEqual(output.count("실행 후: 테이블 | 행 수"), int(applies))
                self.assertEqual(output.count("현재 상태: 테이블 | 행 수"), int(not applies))
                self.assertTrue(result["before"] and result["after"])

    def test_row_count_failure_has_nonzero_exit_and_persisted_evidence(self):
        cursor = FakeCursor()
        cursor.version_delta = 1
        code, result, _, _, _ = self.invoke(["all", "--apply"], cursor)
        self.assertEqual(code, 1)
        self.assertEqual(result["status"], "failed")
        self.assertTrue(all(item["status"] == "failed" for item in result["verification"]))
        self.assertTrue(result["before"] and result["after"])

    def test_expired_snapshot_is_inconclusive_with_zero_exit_and_warning(self):
        cursor = FakeCursor()
        cursor.version_error = "org.apache.iceberg.exceptions.ValidationException: Cannot find snapshot with ID 100"
        code, result, output, _, _ = self.invoke(["all", "--apply"], cursor)
        self.assertEqual(code, 0)
        self.assertEqual(result["status"], "inconclusive")
        self.assertEqual(result["errors"], [])
        self.assertTrue(all(item["status"] == "inconclusive" and item["error"] == cursor.version_error
                            for item in result["verification"]))
        self.assertIn("경고:", output)
        self.assertIn("검증 불가", output)

    def test_current_growth_passes_with_zero_exit_and_normal_write_message(self):
        cursor = FakeCursor()
        cursor.row_delta, cursor.snapshot_delta = 1, 1
        code, result, output, _, _ = self.invoke(["all", "--apply"], cursor)
        self.assertEqual(code, 0)
        self.assertEqual(result["status"], "passed")
        self.assertIn("유지보수는 실행 전 시점의 데이터를 그대로 보존했어요", output)
        self.assertIn("실행 중 새 쓰기가 들어와 현재 행 수는 달라졌어요(정상)", output)
        self.assertIn("snapshot 100 → 101", output)

    def test_connection_and_procedure_failures_are_saved_with_nonzero_exit(self):
        code, result, _, _, _ = self.invoke([], connection_error=RuntimeError("접속 실패"))
        self.assertEqual(code, 1)
        self.assertEqual(result["status"], "failed")
        self.assertIn("접속", result["errors"][0])
        cursor = FakeCursor()
        cursor.fail_on = "CALL lake.system.expire_snapshots"
        code, result, _, _, _ = self.invoke(["all", "--apply"], cursor)
        self.assertEqual(code, 1)
        self.assertEqual(result["operations"][-1]["status"], "failed")
        self.assertTrue(result["after"])

    def test_invalid_hours_are_rejected_before_connect_including_dry_run(self):
        for action in ("orphans", "all", "expire"):
            with self.subTest(action=action), patch.object(maintain, "connect") as connect, \
                    contextlib.redirect_stderr(io.StringIO()) as output, self.assertRaises(SystemExit) as caught:
                maintain.main([action, "--older-than-hours", "23"])
            self.assertEqual(caught.exception.code, 2)
            self.assertIn("24시간", output.getvalue())
            connect.assert_not_called()

    def test_wrapper_forwards_arguments_from_any_working_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "scripts").mkdir()
            shutil.copy(ROOT / "scripts/maintain.sh", root / "scripts/maintain.sh")
            runner = root / "scripts/lab.sh"
            runner.write_text('#!/usr/bin/env bash\npwd\nprintf "%s\\n" "$@"\nexit 7\n')
            runner.chmod(0o755)
            result = subprocess.run(["bash", str(root / "scripts/maintain.sh"), "all", "--apply",
                                     "--older-than-hours", "48"], cwd="/tmp", capture_output=True, text=True)
            self.assertEqual(result.returncode, 7)
            self.assertEqual(Path(result.stdout.splitlines()[0]).resolve(), root.resolve())
            self.assertEqual(result.stdout.splitlines()[1:], ["exec", "-T", "runner", "python", "scripts/maintain.py",
                                                             "all", "--apply", "--older-than-hours", "48"])


if __name__ == "__main__":
    unittest.main()
