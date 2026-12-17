"""Session 04 read-only inspections; run inside the runner container through lab.sh.

Bronze and Silver are read with Spark SELECT only. No DML, MERGE, table change or Silver refresh.
The version order and the MERGE condition repeat scripts/pipeline.py refresh(); tests keep them in step.
"""
import argparse
import json
import re
import time

TABLES = {'orders': ('order_id', '-o1'), 'payments': ('payment_id', '-p1'), 'refunds': ('refund_id', '-r1')}
NAMESPACE = r's0[134]-[a-z0-9-]{3,48}'
TABLE_NAME = r'[a-z_][a-z0-9_]{0,63}'
VERSION_COLUMNS = ('kafka_offset', 'op', 'source_lsn', 'version_rank', 'row_json')
SILVER_COLUMNS = ('is_deleted', 'source_lsn', 'kafka_offset', 'row_json')
PLAN_COLUMNS = ('key', 'op', 'source_lsn', 'kafka_offset', 'silver_lsn', 'silver_offset', 'merge_action')
SNAPSHOT_COLUMNS = ('committed_at', 'snapshot_id', 'operation', 'added_records', 'deleted_records',
                    'total_records', 'added_data_files', 'deleted_data_files')


def models():
    """Silver tables and business keys from scripts/pipeline.py, including tables a student added."""
    from scripts.pipeline import MODELS
    return {table: pk for table, (pk, _) in MODELS.items()}


def spark_cursor():
    from scripts.pipeline import connect
    return connect(wait=True).cursor()


def rows(cursor, sql):
    cursor.execute(sql)
    return cursor.fetchall()


def row_json_sql(alias=''):
    # Same choice as refresh(): a delete keeps its values in before, every other op in after.
    return (f"CASE WHEN get_json_object({alias}payload,'$.op')='d' THEN get_json_object({alias}payload,'$.before') "
            f"ELSE get_json_object({alias}payload,'$.after') END")


def ranked_sql(table, pk):
    """Every Bronze event of the table with its rank inside its key; rank 1 is what MERGE takes."""
    return f"""SELECT key, op, source_lsn, kafka_offset,
        row_number() OVER (PARTITION BY key ORDER BY source_lsn DESC, kafka_offset DESC) AS version_rank
        FROM (SELECT get_json_object({row_json_sql()}, '$.{pk}') AS key,
              get_json_object(payload,'$.op') AS op,
              COALESCE(CAST(get_json_object(payload,'$.source.lsn') AS BIGINT),-1) AS source_lsn,
              kafka_offset
              FROM lake.bronze.{table} WHERE topic='cdc.public.{table}') v"""


def merge_action_sql():
    # The WHEN MATCHED condition of refresh(): only a newer LSN, or the same LSN at a later offset, updates.
    return ("CASE WHEN t.source_lsn IS NULL THEN 'insert' "
            "WHEN s.source_lsn > t.source_lsn OR (s.source_lsn = t.source_lsn AND s.kafka_offset > t.kafka_offset) "
            "THEN 'update' ELSE 'unchanged' END")


def plan_sql(table, pk):
    return f"""SELECT s.key AS key, s.op AS op, s.source_lsn AS source_lsn, s.kafka_offset AS kafka_offset,
        t.source_lsn AS silver_lsn, t.kafka_offset AS silver_offset, {merge_action_sql()} AS merge_action
        FROM ({ranked_sql(table, pk)}) s
        LEFT JOIN lake.silver.{table} t ON CAST(t.{pk} AS STRING) = s.key
        WHERE s.version_rank = 1 AND s.key IS NOT NULL
        ORDER BY merge_action, key"""


def plan(table, pk, limit):
    found = [dict(zip(PLAN_COLUMNS, r)) for r in rows(spark_cursor(), plan_sql(table, pk))]
    counts = {action: sum(1 for r in found if r['merge_action'] == action) for action in ('insert', 'update', 'unchanged')}
    return {'table': table, 'business_key': pk, 'bronze_keys': len(found), 'merge_actions': counts,
            'changes': [r for r in found if r['merge_action'] != 'unchanged'][:limit],
            'scope': 'What the next scripts/pipeline.py refresh would do per key, computed with SELECT only; '
                     'nothing was merged'}


def check_sql(table, pk):
    return f"""SELECT count(*) AS silver_rows, count(DISTINCT {pk}) AS silver_keys,
        sum(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS deleted_rows FROM lake.silver.{table}"""


def check():
    cursor = spark_cursor()
    result = []
    for table, pk in models().items():
        try:
            silver_rows, silver_keys, deleted_rows = rows(cursor, check_sql(table, pk))[0]
            actions = [r[-1] for r in rows(cursor, plan_sql(table, pk))]
        except Exception as error:
            result.append({'table': table, 'error': f'{type(error).__name__}: {str(error)[:200]}'})
            continue
        counts = {action: actions.count(action) for action in ('insert', 'update', 'unchanged')}
        result.append({'table': table, 'business_key': pk, 'silver_rows': silver_rows,
                       'keys_with_more_than_one_row': silver_rows - silver_keys, 'deleted_rows': deleted_rows or 0,
                       'bronze_keys': len(actions), 'next_merge': counts,
                       'in_step_with_bronze': counts['insert'] == 0 and counts['update'] == 0})
    return {'tables': result,
            'scope': 'Silver should hold one row per key, and the next MERGE should change nothing once it has run '
                     'after the last Bronze commit'}


def snapshots_sql(table, limit):
    return f"""SELECT committed_at, snapshot_id, operation,
        summary['added-records'] AS added_records, summary['deleted-records'] AS deleted_records,
        summary['total-records'] AS total_records, summary['added-data-files'] AS added_data_files,
        summary['deleted-data-files'] AS deleted_data_files
        FROM lake.silver.{table}.snapshots ORDER BY committed_at DESC LIMIT {int(limit)}"""


def snapshots(table, limit):
    found = rows(spark_cursor(), snapshots_sql(table, limit))
    return {'table': f'lake.silver.{table}', 'snapshots': [dict(zip(SNAPSHOT_COLUMNS, r)) for r in found],
            'scope': 'Each MERGE that rewrites a file adds a snapshot, even when every row keeps its values'}


def key_of(table, namespace):
    return namespace + TABLES[table][1]


def versions_sql(table, namespace):
    # NAMESPACE allows no quotes, so the literal below is safe for Spark SQL.
    pk = TABLES[table][0]
    return f"""SELECT kafka_offset, op, source_lsn,
        row_number() OVER (ORDER BY source_lsn DESC, kafka_offset DESC) AS version_rank, row_json
        FROM (SELECT kafka_offset, get_json_object(payload,'$.op') AS op,
              COALESCE(CAST(get_json_object(payload,'$.source.lsn') AS BIGINT),-1) AS source_lsn,
              {row_json_sql()} AS row_json
              FROM lake.bronze.{table}
              WHERE get_json_object({row_json_sql()}, '$.{pk}') = '{key_of(table, namespace)}') v
        ORDER BY kafka_offset"""


def silver_sql(table, namespace):
    pk = TABLES[table][0]
    return (f"SELECT is_deleted, source_lsn, kafka_offset, to_json(struct(*)) AS row_json "
            f"FROM lake.silver.{table} WHERE {pk} = '{key_of(table, namespace)}'")


def versions(namespace):
    cursor = spark_cursor()
    result = []
    for table in TABLES:
        bronze = [dict(zip(VERSION_COLUMNS, r)) for r in rows(cursor, versions_sql(table, namespace))]
        silver = [dict(zip(SILVER_COLUMNS, r)) for r in rows(cursor, silver_sql(table, namespace))]
        latest = next((v for v in bronze if v['version_rank'] == 1), None)
        result.append({'table': table, 'key': key_of(table, namespace), 'bronze_versions': bronze,
                       'silver_rows': silver,
                       'silver_has_latest': bool(latest and len(silver) == 1
                                                 and silver[0]['source_lsn'] == latest['source_lsn']
                                                 and silver[0]['kafka_offset'] == latest['kafka_offset'])})
    return {'namespace': namespace, 'tables': result,
            'scope': 'version_rank 1 is the version MERGE takes (source.lsn, then Kafka offset). '
                     'Silver changes only when scripts/pipeline.py runs'}


def wait(namespace, table, events, timeout, interval):
    """Poll until one key has at least the given number of Bronze events. Read-only."""
    pk = TABLES[table][0]
    sql = (f"SELECT count(*) FROM lake.bronze.{table} "
           f"WHERE get_json_object({row_json_sql()}, '$.{pk}') = '{key_of(table, namespace)}'")
    cursor = spark_cursor()
    started, polls = time.monotonic(), 0
    while True:
        polls += 1
        found = rows(cursor, sql)[0][0]
        if found >= events:
            return {'key': key_of(table, namespace), 'table': f'lake.bronze.{table}', 'bronze_events': found,
                    'polls': polls, 'waited_seconds': round(time.monotonic() - started, 2)}
        if time.monotonic() - started > timeout:
            raise TimeoutError(f'{key_of(table, namespace)} has {found} of {events} events in Bronze after {timeout}s; '
                               'check the Flink job before running MERGE')
        time.sleep(interval)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['check', 'plan', 'snapshots', 'versions', 'wait'])
    parser.add_argument('target', nargs='?', help='table for plan and snapshots; namespace for versions and wait')
    parser.add_argument('--limit', type=int, default=10)
    parser.add_argument('--table', choices=list(TABLES), default='refunds')
    parser.add_argument('--events', type=int, default=1)
    parser.add_argument('--timeout', type=int, default=120)
    args = parser.parse_args()
    if not 1 <= args.limit <= 50:
        parser.error('--limit must be between 1 and 50')
    if not 1 <= args.events <= 20:
        parser.error('--events must be between 1 and 20')
    if not 10 <= args.timeout <= 300:
        parser.error('--timeout must be between 10 and 300 seconds')
    if args.action == 'check':
        if args.target:
            parser.error('check takes no target')
        data = check()
    elif args.action in ('plan', 'snapshots'):
        table = args.target or 'refunds'
        if not re.fullmatch(TABLE_NAME, table):
            parser.error('Use a table name from MODELS in scripts/pipeline.py, such as refunds')
        known = models()
        if table not in known:
            parser.error(f'{table} is not in MODELS of scripts/pipeline.py: {", ".join(known)}')
        data = plan(table, known[table], args.limit) if args.action == 'plan' else snapshots(table, args.limit)
    else:
        if not args.target or not re.fullmatch(NAMESPACE, args.target):
            parser.error('Use a namespace such as s01-demo-d or s04-20261218-110000')
        data = versions(args.target) if args.action == 'versions' else wait(args.target, args.table, args.events,
                                                                             args.timeout, 1.0)
    print(json.dumps(data, ensure_ascii=False, default=str, indent=2))


if __name__ == '__main__':
    main()
