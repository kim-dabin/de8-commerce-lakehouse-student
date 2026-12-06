"""Maintain shared pipeline Iceberg tables without controlling the Flink job."""
import argparse
from dataclasses import dataclass
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from scripts.pipeline import connect, query  # noqa: E402

NAMESPACES = ("bronze", "silver", "gold")
BRONZE_TABLES = ("orders", "payments", "refunds")
METADATA_PROPERTIES = {
    "write.metadata.delete-after-commit.enabled": "true",
    "write.metadata.previous-versions-max": "20",
}
BRONZE_PROPERTIES = {**METADATA_PROPERTIES, "flink.max-continuous-empty-commits": "360"}
ACTIONS = ("status", "props", "expire", "orphans", "all")


def literal(value):
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def identifier(value):
    return value if re.fullmatch(r"[a-z_][a-z0-9_]*", value) else "`" + value.replace("`", "``") + "`"


@dataclass(frozen=True)
class Table:
    namespace: str
    name: str

    def __post_init__(self):
        if self.namespace not in NAMESPACES or (self.namespace, self.name) == ("bronze", "cdc_events"):
            raise ValueError("공통 파이프라인의 허용된 테이블만 유지보수할 수 있어요.")

    @property
    def target(self):
        return f"{self.namespace}.{identifier(self.name)}"

    @property
    def sql(self):
        return "lake." + self.target

    @property
    def properties(self):
        return (BRONZE_PROPERTIES if self.namespace == "bronze" and self.name in BRONZE_TABLES
                else METADATA_PROPERTIES)


class Maintenance:
    def __init__(self, cursor, action="status", apply=False, older_than_hours=24, retain_last=5):
        if action not in ACTIONS:
            raise ValueError("status, props, expire, orphans, all 중에서 골라 주세요.")
        if isinstance(older_than_hours, bool) or not isinstance(older_than_hours, int) or older_than_hours < 24:
            raise ValueError("older-than-hours는 24 이상의 정수로 지정하세요. Iceberg 1.10은 dry_run도 "
                             "24시간보다 최근인 기준을 거절해요. 아직 커밋하지 않은 파일을 보호해요.")
        if isinstance(retain_last, bool) or not isinstance(retain_last, int) or retain_last < 1:
            raise ValueError("retain-last는 1 이상의 정수로 지정하세요.")
        self.cursor = cursor
        self.action, self.apply = action, apply
        self.older_than_hours, self.retain_last = older_than_hours, retain_last
        self.tables = []
        self.result = {
            "action": action, "apply": apply, "older_than_hours": older_than_hours,
            "retain_last": retain_last, "status": "running", "legacy_cdc_events": False,
            "tables": [], "skipped": [], "before": {}, "after": {}, "operations": [],
            "row_count_changes": [], "concurrent_writes": [], "verification": [], "errors": [],
        }

    def discover(self):
        existing = {row[0] for row in query(self.cursor, "SHOW NAMESPACES IN lake")}
        for namespace in NAMESPACES:
            if namespace not in existing:
                continue
            for row_namespace, name, temporary in query(self.cursor, f"SHOW TABLES IN lake.{namespace}"):
                # Never follow a returned namespace outside the explicit allowlist.
                if temporary or row_namespace != namespace:
                    continue
                if (namespace, name) == ("bronze", "cdc_events"):
                    self.result["legacy_cdc_events"] = True
                    continue
                table = Table(namespace, name)
                details = query(self.cursor, f"DESCRIBE TABLE EXTENDED {table.sql}")
                provider = next((str(r[1]).lower() for r in details if str(r[0]).strip() == "Provider"), None)
                if provider == "iceberg":
                    self.tables.append(table)
                else:
                    self.result["skipped"].append({"table": table.sql, "reason": "Iceberg 테이블이 아니에요."})
        self.tables = sorted(set(self.tables), key=lambda table: table.sql)
        self.result["tables"] = [table.sql for table in self.tables]
        if self.result["legacy_cdc_events"]:
            print("lake.bronze.cdc_events가 남아 있어요. 이 명령의 유지보수 대상에서 제외해요.")

    @property
    def verifies(self):
        return self.apply and self.action != "status"

    def measure(self, table, pin_rows=False):
        snapshots = query(self.cursor, f"SELECT snapshot_id FROM {table.sql}.snapshots "
                          "ORDER BY committed_at DESC LIMIT 1")
        snapshot_id = int(snapshots[0][0]) if snapshots else None
        suffix = f" VERSION AS OF {snapshot_id}" if pin_rows and snapshot_id is not None else ""
        rows = int(query(self.cursor, f"SELECT count(*) FROM {table.sql}{suffix}")[0][0])
        counts = {key: int(query(self.cursor, f"SELECT count(*) FROM {table.sql}{suffix}")[0][0])
                  for key, suffix in (("snapshots", ".snapshots"),
                                      ("metadata_log", ".metadata_log_entries"))}
        props = dict(query(self.cursor, f"SHOW TBLPROPERTIES {table.sql}"))
        keys = BRONZE_PROPERTIES if table.namespace == "bronze" else METADATA_PROPERTIES
        return {"rows": rows, "snapshot_id": snapshot_id, **counts,
                "properties": {key: props.get(key) for key in keys},
                "expected_properties": dict(table.properties),
                "missing_properties": [key for key in table.properties if key not in props],
                "mismatched_properties": [key for key, value in table.properties.items()
                                          if key in props and props[key] != value]}

    def verify(self, table, before):
        snapshot_id = before["snapshot_id"]
        record = {"table": table.sql, "snapshot_id": snapshot_id, "before_rows": before["rows"]}
        self.result["verification"].append(record)
        if snapshot_id is None:
            record.update(status="skipped", reason="snapshot 없음")
            print(f"{table.sql}: snapshot이 없어 검증 대상에서 제외해요.")
            return
        sql = f"SELECT count(*) FROM {table.sql} VERSION AS OF {snapshot_id}"
        record["sql"] = sql
        try:
            rows = int(query(self.cursor, sql)[0][0])
        except Exception as exc:
            message = str(exc)
            record["error"] = message
            # Thrift wraps Iceberg's missing-snapshot exception. Match its precise
            # message and the requested ID, never arbitrary query/connection errors.
            missing = re.search(rf"Cannot find snapshot with ID\s+{snapshot_id}(?!\d)", message,
                                re.IGNORECASE)
            if missing:
                record["status"] = "inconclusive"
                print(f"경고: {table.sql}: 실행 전 snapshot을 조회할 수 없어 검증 불가예요: {message}")
                return
            record["status"] = "failed"
            self.result["errors"].append(f"{table.sql}의 snapshot 검증 조회에 실패했어요: {message}")
            return
        record.update(after_rows=rows, status="passed" if rows == before["rows"] else "failed")
        if record["status"] == "failed":
            self.result["errors"].append(f"{table.sql}: 실행 전 snapshot {snapshot_id}의 행 수가 "
                                         f"{before['rows']}에서 {rows}로 달라졌어요.")
        else:
            print(f"{table.sql}: 유지보수는 실행 전 시점의 데이터를 그대로 보존했어요.")

    def operation(self, table, step, sql, execute=False, dry_run=False):
        record = {"table": table.sql, "step": step, "sql": sql, "dry_run": dry_run,
                  "status": "planned"}
        self.result["operations"].append(record)
        print(f"{'조회' if dry_run else '적용' if execute else '계획'}: {sql}", flush=True)
        if not execute:
            return
        try:
            if step == "props":
                self.cursor.execute(sql)
                record["status"] = "applied"
                return
            rows = query(self.cursor, sql)
            if step == "orphans":
                record["count"] = len(rows)
                print(f"{table.sql}: {'고아 파일 후보' if dry_run else '삭제 결과'} {len(rows)}개예요.", flush=True)
            else:
                columns = [column[0] for column in self.cursor.description]
                record["results"] = [dict(zip(columns, row)) for row in rows]
            record["status"] = "dry_run" if dry_run else "applied"
        except Exception as exc:
            record.update(status="failed", error=str(exc))
            raise

    def props(self, table):
        props = dict(query(self.cursor, f"SHOW TBLPROPERTIES {table.sql}"))
        changes = {key: value for key, value in table.properties.items() if props.get(key) != value}
        if changes:
            assignments = ", ".join(f"{literal(key)}={literal(value)}" for key, value in changes.items())
            self.operation(table, "props", f"ALTER TABLE {table.sql} SET TBLPROPERTIES ({assignments})", self.apply)

    def expire(self, table):
        sql = (f"CALL lake.system.expire_snapshots(table => {literal(table.target)}, "
               f"older_than => TIMESTAMP {literal(self.result['cutoff'])}, retain_last => {self.retain_last})")
        self.operation(table, "expire", sql, self.apply)

    def orphans(self, table):
        sql = (f"CALL lake.system.remove_orphan_files(table => {literal(table.target)}, "
               f"older_than => TIMESTAMP {literal(self.result['cutoff'])}, prefix_listing => true")
        # Count candidates even in plan mode. Never delete after a failed dry run.
        self.operation(table, "orphans", sql + ", dry_run => true)", True, dry_run=True)
        if self.apply:
            self.operation(table, "orphans", sql + ", dry_run => false)", True)

    def execute(self):
        try:
            self.discover()
            for table in self.tables:
                self.result["before"][table.sql] = self.measure(table, pin_rows=self.verifies)
            if self.action in ("expire", "orphans", "all"):
                # Format and parse in the same server session timezone, without SET commands.
                cutoff, zone = query(self.cursor, "SELECT CAST(current_timestamp() - "
                                     f"INTERVAL {self.older_than_hours} HOURS AS STRING), current_timezone()")[0]
                self.result.update(cutoff=cutoff, cutoff_timezone=zone)
            steps = ("props", "expire", "orphans") if self.action == "all" else (self.action,)
            for step in steps:
                if step != "status":
                    for table in self.tables:
                        getattr(self, step)(table)
        except Exception as exc:
            self.result["errors"].append(f"유지보수 중 실패했어요: {exc}")
        finally:
            # Preserve after measurements and partial progress even when a procedure fails.
            for table in self.tables:
                try:
                    self.result["after"][table.sql] = self.measure(table)
                except Exception as exc:
                    self.result["errors"].append(f"{table.sql}의 실행 후 측정에 실패했어요: {exc}")
            for table in self.tables:
                before = self.result["before"].get(table.sql)
                if before is None:
                    continue
                after = self.result["after"].get(table.sql)
                change = {"table": table.sql, "before": before["rows"],
                          "after": after["rows"] if after else None,
                          "before_snapshot_id": before["snapshot_id"],
                          "after_snapshot_id": after["snapshot_id"] if after else None}
                if after and before["rows"] != after["rows"]:
                    self.result["row_count_changes"].append(change)
                if after and before["snapshot_id"] != after["snapshot_id"]:
                    self.result["concurrent_writes"].append(change)
                    detail = "실행 중 새 쓰기가 들어와 현재 행 수는 달라졌어요(정상)" if before["rows"] != after["rows"] else "실행 중 다른 쓰기가 있었어요(정상)"
                    print(f"{table.sql}: {detail}. 행 수 {before['rows']} → {after['rows']}, "
                          f"snapshot {before['snapshot_id']} → {after['snapshot_id']}")
                if self.verifies:
                    self.verify(table, before)
            inconclusive = any(item["status"] == "inconclusive" for item in self.result["verification"])
            self.result["status"] = "failed" if self.result["errors"] else "inconclusive" if inconclusive else "passed"
        return self.result


def print_measurements(result):
    phases = ((("before", "실행 전"), ("after", "실행 후"))
              if result["apply"] and result["action"] != "status" else (("after", "현재 상태"),))
    for phase, label in phases:
        print(f"{label}: 테이블 | 행 수 | snapshot id | snapshot 수 | metadata_log 수 | 속성 값 | 누락 | 값 다름")
        for table, values in result[phase].items():
            props = ", ".join(f"{k}={v if v is not None else '없음'}" for k, v in values["properties"].items())
            print(f"{table} | {values['rows']} | {values['snapshot_id'] if values['snapshot_id'] is not None else 'snapshot 없음'} | {values['snapshots']} | {values['metadata_log']} | {props} | "
                  f"{', '.join(values['missing_properties']) or '없음'} | "
                  f"{', '.join(values['mismatched_properties']) or '없음'}")


def main(argv=None):
    parser = argparse.ArgumentParser(description="공통 Bronze·Silver·Gold Iceberg 테이블을 유지보수해요.")
    parser.add_argument("action", nargs="?", default="status", choices=ACTIONS, help="기본은 읽기 전용 status예요.")
    parser.add_argument("--apply", action="store_true", help="변경을 적용해요. 생략하면 계획과 고아 파일 후보 수만 확인해요.")
    parser.add_argument("--older-than-hours", type=int, default=24, help="24 이상, 기본 24시간이에요.")
    parser.add_argument("--retain-last", type=int, default=5, help="만료에서 보존할 최근 snapshot 수예요. 기본 5개예요.")
    args = parser.parse_args(argv)
    try:
        maintenance = Maintenance(None, **vars(args))
    except ValueError as exc:
        parser.error(str(exc))
    started = datetime.now(timezone.utc)
    result = maintenance.result
    run = started.strftime("%Y%m%dT%H%M%S%fZ")
    out = ROOT / "artifacts/runs" / f"maintenance-{run}.json"
    # Reserve the report before doing any table maintenance.
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("x", encoding="utf-8") as report:
        try:
            with connect() as conn:
                cursor = conn.cursor()
                try:
                    maintenance.cursor = cursor
                    maintenance.execute()
                finally:
                    cursor.close()
        except Exception as exc:
            result["errors"].append(f"접속 또는 세션 처리에 실패했어요: {exc}")
            result["status"] = "failed"
        result.update(run=run, started_at=started.isoformat(),
                      finished_at=datetime.now(timezone.utc).isoformat())
        json.dump(result, report, ensure_ascii=False, indent=2, default=str)
        report.write("\n")
    print_measurements(result)
    print(json.dumps(result, ensure_ascii=False, default=str))
    print(f"{'실패했어요' if result['status'] == 'failed' else '확인했어요'}. 결과: artifacts/runs/{out.name}")
    return 1 if result["status"] == "failed" else 0


if __name__ == "__main__":
    raise SystemExit(main())
