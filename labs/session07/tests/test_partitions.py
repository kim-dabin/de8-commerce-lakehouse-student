"""Validate partition SQL contracts with a fake cursor, without Spark."""
import contextlib
from datetime import date
import importlib.util
import io
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import textwrap
import types
import unittest
from unittest.mock import patch

if importlib.util.find_spec("pyhive") is None:
    with patch.dict(sys.modules, {"pyhive": types.SimpleNamespace(hive=None)}):
        from labs.session07 import lab
else:
    from labs.session07 import lab

ROOT = Path(__file__).resolve().parents[3]


class PartitionCursor:
    """Model separate data rows and file counts, not a Spark SQL executor."""
    def __init__(self):
        self.queries, self.rows, self.description, self.existing = [], [], [], []
        self.props = {}
        self.data = {day: [] for day in lab.PARTITION_DATES}
        self.files = {day: 0 for day in self.data}
        self.compact_fault = None

    def execute(self, sql):
        self.queries.append(sql)
        self.rows, self.description = [], []
        if sql.startswith(("CREATE NAMESPACE", "CREATE TABLE", "DROP TABLE", "SET spark.sql.session.timeZone=")):
            return
        if sql.startswith("SHOW TABLES"):
            self.rows = self.existing
        elif sql.startswith("SHOW TBLPROPERTIES"):
            self.rows = list(self.props.items())
        elif sql.startswith("ALTER TABLE"):
            key, value = re.search(r"\('([^']+)'='(.*)'\)$", sql).groups()
            self.props[key] = value.replace("''", "'")
        elif sql.startswith("INSERT INTO"):
            amount, day = re.search(r", (\d+), DATE '([^']+)'\)$", sql).groups()
            self.data[day].append(int(amount))
            self.files[day] += 1
        elif sql.startswith("SELECT partition.event_date"):
            self.rows = [(date.fromisoformat(day), count, count * 400)
                         for day, count in self.files.items() if count]
        elif sql.startswith("SELECT event_date"):
            self.rows = [(date.fromisoformat(day), len(values), sum(values))
                         for day, values in self.data.items() if values]
        elif sql.startswith("CALL lake.system.rewrite_data_files"):
            for day in lab.PARTITION_DATES[:-1]:
                if self.compact_fault != "no-reduction":
                    self.files[day] = 1
            if self.compact_fault == "active":
                self.files[lab.ACTIVE_DATE] = 1
            elif self.compact_fault == "rows":
                self.data[lab.PARTITION_DATES[0]].append(0)
            elif self.compact_fault == "checksum":
                self.data[lab.ACTIVE_DATE][0] += 1
            self.description = [(key,) for key in ("rewritten_data_files_count", "added_data_files_count")]
            self.rows = [(9, 3)]
        else:
            raise AssertionError("가짜 cursor가 모르는 SQL이에요: " + sql)

    def fetchall(self):
        return self.rows


class PartitionTests(unittest.TestCase):
    def setUp(self):
        self.output = io.StringIO()
        quiet = contextlib.redirect_stdout(self.output)
        quiet.__enter__()
        self.addCleanup(quiet.__exit__, None, None, None)
        self.cur = PartitionCursor()
        self.lesson = lab.PartitionLesson(self.cur, "s07-test")

    def grown(self, commits=3):
        self.lesson.prepare()
        self.lesson.grow(commits)

    def compacted(self):
        self.grown()
        self.lesson.compact()

    def test_literal_escapes_quotes_and_backslashes_for_spark(self):
        self.assertEqual(lab.literal("a'b"), r"'a\'b'")
        self.assertEqual(lab.literal(r"a\b"), r"'a\\b'")
        self.assertEqual(lab.literal("a\\'b"), r"'a\\\'b'")

    def test_partition_table_is_separate_and_uses_validated_run_id(self):
        self.assertEqual(self.lesson.tables, {"partitioned": "lake.lesson07.s07_test_partitioned"})
        for run_id in ("s06-test", "s07-a.b", "s07-a;DROP", "s07-A", "s07-a\n"):
            with self.subTest(run_id=run_id), self.assertRaises(ValueError):
                lab.PartitionLesson(self.cur, run_id)
        self.assertEqual(self.cur.queries, [])
        self.assertEqual(set(lab.Lesson(None, "s07-test").tables), {"plain", "tuned", "inc"})

    def test_prepare_identity_date_partition_and_no_session_changes(self):
        self.lesson.prepare()
        creates = [q for q in self.cur.queries if q.startswith("CREATE TABLE")]
        self.assertEqual(creates, ["CREATE TABLE lake.lesson07.s07_test_partitioned "
                                  "(event_id STRING, amount BIGINT, event_date DATE) "
                                  "USING iceberg PARTITIONED BY (event_date)"])
        self.assertEqual(self.lesson.measurements[-1]["partitions"], {})
        self.assertFalse(any(q.startswith("SET ") for q in self.cur.queries))

    def test_prepare_exact_collision_scope_before_create(self):
        for namespace, table, collision in (
            ("lesson07", "s07_test_partitioned", True),
            ("lesson07", "s07_other_partitioned", False),
            ("lesson07", "s07_test_partitioned_backup", False),
            ("lesson07", "s07_test_plain", False),
        ):
            cur = PartitionCursor()
            cur.existing = [(namespace, table, False)]
            lesson = lab.PartitionLesson(cur, "s07-test")
            with self.subTest(table=table):
                if collision:
                    with self.assertRaises(ValueError):
                        lesson.prepare()
                    self.assertFalse(any(q.startswith("CREATE TABLE") for q in cur.queries))
                else:
                    lesson.prepare()

    def test_fixed_dates_equal_commits_deterministic_totals_and_saved_files(self):
        self.grown()
        self.assertEqual(lab.PARTITION_DATES, ("2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"))
        self.assertEqual(len([q for q in self.cur.queries if q.startswith("INSERT")]), 12)
        grow = self.lesson.state()["grow"]
        self.assertEqual(grow["commits"], 3)
        for day in lab.PARTITION_DATES:
            self.assertEqual(grow["partitions"][day], {"data_files": 3, "data_bytes": 1200,
                                                     "rows": 3, "checksum": 600})
        self.assertFalse(any("all_data_files" in q for q in self.cur.queries))
        files_sql = next(q for q in self.cur.queries if "partition.event_date" in q)
        self.assertIn(".files WHERE content = 0 GROUP BY partition.event_date", files_sql)

    def test_invalid_counts_and_repeat_grow_rejected_before_inserts(self):
        for value in (0, 1, -1, True, 1.5):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.lesson.grow(value)
        self.assertEqual(self.cur.queries, [])
        self.grown()
        self.cur.queries.clear()
        with self.assertRaises(ValueError):
            self.lesson.grow()
        self.assertFalse(any(q.startswith("INSERT") for q in self.cur.queries))

    def test_partial_grow_without_baseline_is_not_replayed(self):
        self.cur.data[lab.ACTIVE_DATE] = [100]
        self.cur.files[lab.ACTIVE_DATE] = 1
        with self.assertRaises(ValueError):
            self.lesson.grow()
        self.assertFalse(any(q.startswith("INSERT") for q in self.cur.queries))

    def test_compact_where_named_arguments_columns_and_partition_invariants(self):
        self.compacted()
        calls = [q for q in self.cur.queries if q.startswith("CALL")]
        self.assertEqual(calls, ["CALL lake.system.rewrite_data_files(table => 'lesson07.s07_test_partitioned', "
                                 "where => 'event_date < DATE \\'2026-01-04\\'', options => map('min-input-files','2'))"])
        self.assertIn(r"\'2026-01-04\'", calls[0])
        self.assertNotIn("''2026-01-04''", calls[0])
        self.assertEqual(self.cur.files, dict.fromkeys(lab.PARTITION_DATES[:-1], 1) | {lab.ACTIVE_DATE: 3})
        self.assertTrue(self.lesson.verify())
        result = next(r for r in self.lesson.records if r.get("procedure"))
        self.assertEqual(result["columns"], ["rewritten_data_files_count", "added_data_files_count"])
        self.assertEqual(result["results"], [{"rewritten_data_files_count": 9, "added_data_files_count": 3}])

    def test_compact_rejects_no_reduction_active_rewrite_and_data_changes(self):
        for fault in ("no-reduction", "active", "rows", "checksum"):
            cur = PartitionCursor()
            lesson = lab.PartitionLesson(cur, "s07-test")
            lesson.grow()
            cur.compact_fault = fault
            with self.subTest(fault=fault), self.assertRaises(AssertionError):
                lesson.compact()
            self.assertNotIn("compact", lesson.state())
            self.assertFalse(lesson.verify())

    def test_compact_and_append_require_prior_stage_and_reject_repeats(self):
        for action in (self.lesson.compact, self.lesson.append):
            with self.assertRaises(ValueError):
                action()
        self.compacted()
        with self.assertRaises(ValueError):
            self.lesson.compact()
        self.lesson.append()
        self.cur.queries.clear()
        with self.assertRaises(ValueError):
            self.lesson.append()
        self.assertFalse(any(q.startswith(("INSERT", "CALL")) for q in self.cur.queries))

    def test_append_only_active_and_closed_files_stay_fixed_across_instances(self):
        self.compacted()
        self.cur.queries.clear()
        another = lab.PartitionLesson(self.cur, "s07-test")
        another.append()
        writes = [q for q in self.cur.queries if q.startswith("INSERT")]
        self.assertEqual(writes, [f"INSERT INTO lake.lesson07.s07_test_partitioned VALUES "
                                  f"('2026-01-04-e{n}', {100 * n}, DATE '2026-01-04')" for n in (4, 5)])
        self.assertEqual(self.cur.files, dict.fromkeys(lab.PARTITION_DATES[:-1], 1) | {lab.ACTIVE_DATE: 5})
        current = another.measure()
        self.assertEqual(current[lab.ACTIVE_DATE]["rows"], 5)
        self.assertEqual(current[lab.ACTIVE_DATE]["checksum"], 1500)
        self.assertTrue(lab.PartitionLesson(self.cur, "s07-test").verify())

    def test_verify_rejects_missing_baselines_and_damaged_partition_state(self):
        self.assertFalse(self.lesson.verify())
        for fault in ("closed-files", "active-files", "rows", "checksum", "new-date", "missing-date"):
            cur = PartitionCursor()
            lesson = lab.PartitionLesson(cur, "s07-test")
            lesson.all()
            if fault == "closed-files":
                cur.files[lab.PARTITION_DATES[0]] += 1
            elif fault == "active-files":
                cur.files[lab.ACTIVE_DATE] = 3
            elif fault == "rows":
                cur.data[lab.PARTITION_DATES[0]].append(0)
            elif fault == "checksum":
                cur.data[lab.ACTIVE_DATE][0] += 1
            elif fault == "new-date":
                cur.data["2026-01-05"], cur.files["2026-01-05"] = [100], 1
            else:
                cur.data[lab.PARTITION_DATES[0]], cur.files[lab.PARTITION_DATES[0]] = [], 0
            with self.subTest(fault=fault):
                self.assertFalse(lab.PartitionLesson(cur, "s07-test").verify())

    def test_verify_remembers_failure_after_repair(self):
        self.compacted()
        self.cur.data[lab.ACTIVE_DATE][0] += 1
        self.assertFalse(self.lesson.verify())
        self.cur.data[lab.ACTIVE_DATE][0] -= 1
        self.assertFalse(self.lesson.verify())

    def test_all_custom_counts_and_json_records(self):
        self.lesson.all(commits=4, active_commits=3)
        self.assertTrue(self.lesson.records[-1]["match"])
        self.assertEqual(self.cur.files[lab.ACTIVE_DATE], 7)
        self.assertEqual(sum(self.cur.data[lab.ACTIVE_DATE]), 2800)
        lines = [json.loads(line) for line in self.output.getvalue().splitlines()]
        self.assertEqual(lines, self.lesson.records)
        self.assertTrue(all(r["run_id"] == "s07-test" for r in lines))
        self.assertTrue(all("lake.lesson07.s07_test_partitioned" in q or
                            q in ("CREATE NAMESPACE IF NOT EXISTS lake.lesson07", "SHOW TABLES IN lake.lesson07") or
                            q.startswith("CALL lake.system.rewrite_data_files(table => 'lesson07.s07_test_partitioned'")
                            for q in self.cur.queries))

    def test_all_order_and_every_stop_after(self):
        for stop in (*lab.PARTITION_STEPS, None):
            called = []
            with contextlib.ExitStack() as stack:
                for step in lab.PARTITION_STEPS:
                    name = step.removeprefix("partition-")
                    stack.enter_context(patch.object(self.lesson, name,
                        side_effect=lambda *args, step=step: called.append((step, args)) or True))
                self.lesson.all(4, stop, 3)
            wanted = list(lab.PARTITION_STEPS[:lab.PARTITION_STEPS.index(stop) + 1]) if stop else list(lab.PARTITION_STEPS)
            self.assertEqual([step for step, _ in called], wanted)
            if "partition-grow" in wanted:
                self.assertEqual(dict(called)["partition-grow"], (4,))
            if "partition-append" in wanted:
                self.assertEqual(dict(called)["partition-append"], (3,))

    def test_all_invalid_arguments_before_sql_and_failed_verify(self):
        for kwargs in ({"commits": 1}, {"active_commits": 0}, {"stop_after": "grow"}):
            with self.assertRaises(ValueError):
                self.lesson.all(**kwargs)
        self.assertEqual(self.cur.queries, [])
        with contextlib.ExitStack() as stack:
            for step in lab.PARTITION_STEPS:
                stack.enter_context(patch.object(self.lesson, step.removeprefix("partition-"), return_value=False))
            with self.assertRaises(AssertionError):
                self.lesson.all()

    def test_cli_validation_before_connect_and_partition_dispatch(self):
        for args in (("partition-all", "--run-id", "s07-x", "--stop-after", "grow"),
                     ("all", "--run-id", "s07-x", "--stop-after", "partition-grow"),
                     ("partition-grow", "--run-id", "s07-x", "--partition-commits", "1"),
                     ("partition-append", "--run-id", "s07-x", "--active-commits", "0"),
                     ("partition-prepare", "--run-id", "s06-invalid")):
            with self.subTest(args=args), patch.object(lab, "connect") as connect, \
                    patch.object(sys, "argv", ["lab.py", *args]), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises((ValueError, SystemExit)):
                    lab.main()
                connect.assert_not_called()
        for action, method, args, expected_args in (
            ("partition-all", "all", ["--partition-commits", "4", "--active-commits", "3",
                                      "--stop-after", "partition-compact"], (4, "partition-compact", 3)),
            ("partition-grow", "grow", ["--partition-commits", "4"], (4,)),
            ("partition-append", "append", ["--active-commits", "3"], (3,)),
            ("partition-prepare", "prepare", [], ()),
            ("partition-measure", "measure", [], ()),
            ("partition-verify", "verify", [], ()),
        ):
            with self.subTest(action=action), patch.object(lab, "connect"), \
                    patch.object(lab.PartitionLesson, method, return_value=True) as called, \
                    patch.object(sys, "argv", ["lab.py", action, "--run-id", "s07-test", *args]):
                lab.main()
                called.assert_called_once_with(*expected_args)
        with patch.object(lab, "connect"), patch.object(lab.PartitionLesson, "verify", return_value=False), \
                patch.object(sys, "argv", ["lab.py", "partition-verify", "--run-id", "s07-test"]):
            with self.assertRaises(AssertionError):
                lab.main()

    def test_cli_clean_exact_four_tables_without_discovery_or_other_run_namespace(self):
        cur = self.cur
        cur.existing = [("lesson07", "s07_other_partitioned", False),
                        ("lesson07", "s07_test_partitioned_backup", False),
                        ("bronze", "s07_test_partitioned", False)]
        with patch.object(lab, "connect") as connect, \
                patch.object(sys, "argv", ["lab.py", "clean", "--run-id", "s07-test"]):
            connect.return_value.__enter__.return_value.cursor.return_value = cur
            lab.main()
        self.assertEqual(cur.queries, ["SET spark.sql.session.timeZone=UTC"] +
                         [f"DROP TABLE IF EXISTS lake.lesson07.s07_test_{t} PURGE"
                          for t in ("plain", "tuned", "inc", "partitioned")])


class PartitionDemoTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        (self.root / "labs/session07").mkdir(parents=True)
        (self.root / "scripts").mkdir()
        shutil.copy(ROOT / "labs/session07/demo.sh", self.root / "labs/session07/demo.sh")
        runner = self.root / "scripts/lab.sh"
        runner.write_text("#!/usr/bin/env python3\n" + textwrap.dedent(f"""
            import importlib.util
            import os
            import sys
            import types
            sys.path.insert(0, {str(ROOT)!r})
            if importlib.util.find_spec('pyhive') is None:
                sys.modules['pyhive'] = types.SimpleNamespace(hive=None)
            from labs.session07 import lab
            class Cursor:
                def execute(self, sql):
                    self.rows = [('lesson07', os.environ['PARTITION_EXISTING'], False)] if sql == 'SHOW TABLES IN lake.lesson07' and os.environ.get('PARTITION_EXISTING') else []
                def fetchall(self):
                    return self.rows
            class Connection:
                def __enter__(self): return self
                def __exit__(self, *args): pass
                def cursor(self): return Cursor()
            class PartitionLesson(lab.PartitionLesson):
                def all(self, commits=3, stop_after=None, active_commits=2):
                    self.record('partition-all', commits=commits, stop_after=stop_after)
            lab.PartitionLesson = PartitionLesson
            lab.connect = Connection
            sys.argv = ['-', *sys.argv[sys.argv.index('-') + 1:]]
            exec(compile(sys.stdin.read(), 'demo-stdin', 'exec'))
        """))
        runner.chmod(0o755)

    def run_demo(self, *args, existing=""):
        return subprocess.run(["bash", str(self.root / "labs/session07/demo.sh"), "--partitions", *args],
                              cwd=self.root, env={**os.environ, "PARTITION_EXISTING": existing},
                              capture_output=True, text=True)

    def test_two_fixed_sets_and_stop_stages(self):
        result = self.run_demo()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([(r["run_id"], r["stop_after"], r["commits"]) for r in
                          map(json.loads, result.stdout.splitlines())],
                         [("s07-demo-partition-grow", "partition-grow", 3),
                          ("s07-demo-partition-compact", "partition-compact", 3)])

    def test_second_set_collision_stops_before_any_changes(self):
        result = self.run_demo(existing="s07_demo_partition_compact_partitioned")
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, "")
        self.assertIn("s07-demo-partition-compact", result.stderr)

    def test_unrelated_table_does_not_block_and_fresh_only_cleans_partition_sets(self):
        result = self.run_demo(existing="s07_demo_trap_inc")
        self.assertEqual(result.returncode, 0, result.stderr)
        log = self.root / "logs with spaces/partitions.jsonl"
        result = self.run_demo("--fresh", "--log", str(log), existing="s07_demo_partition_compact_partitioned")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(log.read_text(), result.stdout)
        cleans = [r for r in map(json.loads, result.stdout.splitlines()) if r["step"] == "clean"]
        self.assertEqual([r["tables"] for r in cleans],
                         [["lake.lesson07.s07_demo_partition_grow_partitioned"],
                          ["lake.lesson07.s07_demo_partition_compact_partitioned"]])


if __name__ == "__main__":
    unittest.main()
