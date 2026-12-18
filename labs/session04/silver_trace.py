"""Session 04 read-only inspections; run inside the runner container through lab.sh.

Bronze and Silver are read with Spark SELECT only. No DML, MERGE, table change or Silver refresh.
The version order and the MERGE condition repeat scripts/pipeline.py refresh(); tests keep them in step.
"""
import argparse
import json
import re
import time
import unicodedata

TABLES = {'orders': ('order_id', '-o1'), 'payments': ('payment_id', '-p1'), 'refunds': ('refund_id', '-r1')}
# Business values shown by versions; the full row stays in --json.
SHOWN = {'orders': ('status',), 'payments': ('amount', 'status'), 'refunds': ('amount', 'status')}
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


def key_columns(pk):
    """A MODELS key is one column name or a tuple of names (composite key)."""
    return (pk,) if isinstance(pk, str) else tuple(pk)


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
    cols = key_columns(pk)
    keys = ', '.join(f"get_json_object({row_json_sql()}, '$.{k}') AS {k}" for k in cols)
    return f"""SELECT {', '.join(cols)}, op, source_lsn, kafka_offset,
        row_number() OVER (PARTITION BY {', '.join(cols)} ORDER BY source_lsn DESC, kafka_offset DESC) AS version_rank
        FROM (SELECT {keys},
              get_json_object(payload,'$.op') AS op,
              COALESCE(CAST(get_json_object(payload,'$.source.lsn') AS BIGINT),-1) AS source_lsn,
              kafka_offset
              FROM lake.bronze.{table} WHERE topic='cdc.public.{table}') v"""


def merge_action_sql():
    # The WHEN MATCHED condition of refresh(): only a newer LSN, or the same LSN at a later offset, updates.
    return ("CASE WHEN t.source_lsn IS NULL THEN 'insert' "
            "WHEN s.source_lsn > t.source_lsn OR (s.source_lsn = t.source_lsn AND s.kafka_offset > t.kafka_offset) "
            "THEN 'update' ELSE 'unchanged' END")


def plan_sql(table, pk, silver_exists=True):
    # Like the MERGE ON clause: every key column must match, and a key with any NULL column is left out.
    # Before the first refresh() the Silver table does not exist yet, so every key is an insert.
    cols = key_columns(pk)
    on = ' AND '.join(f'CAST(t.{k} AS STRING) = s.{k}' for k in cols)
    present = ' AND '.join(f's.{k} IS NOT NULL' for k in cols)
    silver = (f"LEFT JOIN lake.silver.{table} t ON {on}" if silver_exists else
              "LEFT JOIN (SELECT CAST(NULL AS BIGINT) AS source_lsn, CAST(NULL AS BIGINT) AS kafka_offset) t ON false")
    return f"""SELECT concat_ws(' | ', {', '.join('s.' + k for k in cols)}) AS key, s.op AS op,
        s.source_lsn AS source_lsn, s.kafka_offset AS kafka_offset,
        t.source_lsn AS silver_lsn, t.kafka_offset AS silver_offset, {merge_action_sql()} AS merge_action
        FROM ({ranked_sql(table, pk)}) s
        {silver}
        WHERE s.version_rank = 1 AND {present}
        ORDER BY merge_action, key"""


def table_exists(cursor, layer, table):
    return any(r[1] == table for r in rows(cursor, f"SHOW TABLES IN lake.{layer} LIKE '{table}'"))


def plan(table, pk, limit):
    cursor = spark_cursor()
    if not table_exists(cursor, 'bronze', table):
        raise SystemExit(f'lake.bronze.{table}가 없어요. 원천 테이블·토픽·Flink Bronze 연결부터 해요.')
    exists = table_exists(cursor, 'silver', table)
    found = [dict(zip(PLAN_COLUMNS, r)) for r in rows(cursor, plan_sql(table, pk, exists))]
    counts = {action: sum(1 for r in found if r['merge_action'] == action) for action in ('insert', 'update', 'unchanged')}
    return {'table': table, 'business_key': pk, 'silver_table_exists': exists, 'bronze_keys': len(found),
            'merge_actions': counts,
            'changes': [r for r in found if r['merge_action'] != 'unchanged'][:limit],
            'scope': 'What the next scripts/pipeline.py refresh would do per key, computed with SELECT only; '
                     'nothing was merged'}


def check_sql(table, pk):
    return f"""SELECT count(*) AS silver_rows, count(DISTINCT {', '.join(key_columns(pk))}) AS silver_keys,
        sum(CASE WHEN is_deleted THEN 1 ELSE 0 END) AS deleted_rows FROM lake.silver.{table}"""


def check():
    cursor = spark_cursor()
    result = []
    for table, pk in models().items():
        try:
            for layer in ('bronze', 'silver'):
                if not table_exists(cursor, layer, table):
                    raise LookupError(f'no {layer.capitalize()} table yet')
            silver_rows, silver_keys, deleted_rows = rows(cursor, check_sql(table, pk))[0]
            actions = [r[-1] for r in rows(cursor, plan_sql(table, pk))]
        except LookupError as error:
            result.append({'table': table, 'business_key': pk, 'error': str(error)})
            continue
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


def table_arg(name):
    # plan and snapshots take the MODELS name; lake.silver.payments, silver.payments or lake.bronze.payments also work.
    return re.sub(r'^(lake\.)?(bronze|silver)\.', '', name)


def width(text):
    return sum(2 if unicodedata.east_asian_width(c) in 'WF' else 1 for c in text)


def table_lines(headers, body):
    """A plain text table; Korean letters take two columns in a terminal."""
    cells = [[str(h) for h in headers]] + [['-' if v is None else str(v) for v in r] for r in body]
    widths = [max(width(r[i]) for r in cells) for i in range(len(headers))]
    return ['  '.join(c + ' ' * (w - width(c)) for c, w in zip(r, widths)).rstrip() for r in cells]


def shown_values(table, row_json):
    values = json.loads(row_json) if row_json else {}
    return [values.get(c) for c in SHOWN[table]]


def render_check(data):
    lines = ['Silver 점검 (SELECT만 했어요. MERGE는 하지 않았어요)']
    body = []
    for t in data['tables']:
        if 'error' in t:
            note = {'no Bronze table yet': 'Bronze 테이블 없음: 원천·토픽·Flink 연결부터',
                    'no Silver table yet': 'Silver 테이블 없음: MERGE를 한 번 돌리면 생겨요'}.get(t['error'], t['error'][:80])
            body.append([t['table'], ', '.join(key_columns(t['business_key'])) if 'business_key' in t else '',
                         '', '', '', '', note])
            continue
        n = t['next_merge']
        body.append([t['table'], ', '.join(key_columns(t['business_key'])), t['silver_rows'],
                     t['keys_with_more_than_one_row'], t['deleted_rows'],
                     f"{n['insert']} / {n['update']} / {n['unchanged']}", '예' if t['in_step_with_bronze'] else '아니요'])
    lines += table_lines(['테이블', '업무 키', 'Silver 행', '키당 2행↑', '삭제 표시',
                          '다음 MERGE insert / update / unchanged', 'Bronze 따라옴'], body)
    lines.append('볼 곳: 키당 2행↑는 0이어야 해요. MERGE 직후라면 insert·update가 0이고 Bronze 따라옴이 예예요.')
    return lines


def render_plan(data):
    n = data['merge_actions']
    lines = [f"lake.silver.{data['table']} 다음 MERGE 미리보기 (SELECT로 계산만, MERGE는 하지 않았어요)",
             f"업무 키 {', '.join(key_columns(data['business_key']))} · Bronze 키 {data['bronze_keys']}개 → "
             f"insert {n['insert']} · update {n['update']} · unchanged {n['unchanged']}"]
    if not data.get('silver_table_exists', True):
        lines.append(f"lake.silver.{data['table']}가 아직 없어요. 첫 MERGE가 테이블을 만들고 모든 키를 insert해요.")
    if data['changes']:
        total = n['insert'] + n['update']
        shown = f" (앞의 {len(data['changes'])}개만, --limit로 늘려요)" if total > len(data['changes']) else ''
        lines.append(f"바뀔 키 {total}개{shown}:")
        lines += table_lines(['키', 'op', 'source_lsn', 'kafka_offset', 'Silver lsn', 'Silver offset', '할 일'],
                             [[c['key'], c['op'], c['source_lsn'], c['kafka_offset'], c['silver_lsn'],
                               c['silver_offset'], c['merge_action']] for c in data['changes']])
    else:
        lines.append('바뀔 키가 없어요. 지금 MERGE해도 Silver 값은 그대로예요.')
    lines.append('볼 곳: 새 변경을 넣은 키가 insert(Silver에 없음) 또는 update(Silver보다 새 버전)로 나와야 해요.')
    return lines


def render_snapshots(data):
    lines = [f"{data['table']} snapshot (위가 최신)"]
    lines += table_lines(['committed_at', 'operation', 'added_records', 'deleted_records', 'total_records',
                          'added_files', 'deleted_files'],
                         [[str(r['committed_at'])[:19], r['operation'], r['added_records'], r['deleted_records'],
                           r['total_records'], r['added_data_files'], r['deleted_data_files']]
                          for r in data['snapshots']])
    lines.append('볼 곳: 새 변경 없이 돌린 MERGE는 overwrite이고 added_records = deleted_records, total_records 그대로예요.')
    return lines


def render_versions(data):
    lines = [f"키 {data['namespace']}의 Bronze 버전과 Silver 행 (순위 1이 MERGE가 고르는 버전)"]
    for t in data['tables']:
        shown = list(SHOWN[t['table']])
        lines += ['', f"[{t['table']}] {t['key']}", 'Bronze 버전 (offset 순):']
        if t['bronze_versions']:
            lines += table_lines(['kafka_offset', 'op', 'source_lsn', '순위'] + shown,
                                 [[v['kafka_offset'], v['op'], v['source_lsn'], v['version_rank']]
                                  + shown_values(t['table'], v['row_json']) for v in t['bronze_versions']])
        else:
            lines.append('  (없음)')
        lines.append('Silver 행:')
        if t['silver_rows']:
            lines += table_lines(['is_deleted', 'source_lsn', 'kafka_offset'] + shown,
                                 [[str(r['is_deleted']).lower(), r['source_lsn'], r['kafka_offset']]
                                  + shown_values(t['table'], r['row_json']) for r in t['silver_rows']])
        else:
            lines.append('  (없음. 아직 MERGE 전이에요)')
        lines.append(f"Silver가 순위 1 버전을 가짐: {'예' if t['silver_has_latest'] else '아니요'}")
    return lines


def render_wait(data):
    return [f"{data['table']}에 {data['key']} 이벤트 {data['bronze_events']}개 보여요 "
            f"({data['waited_seconds']}초 기다림)"]


RENDER = {'check': render_check, 'plan': render_plan, 'snapshots': render_snapshots, 'versions': render_versions,
          'wait': render_wait}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['check', 'plan', 'snapshots', 'versions', 'wait'])
    parser.add_argument('target', nargs='?', help='table for plan and snapshots; namespace for versions and wait')
    parser.add_argument('--limit', type=int, default=10)
    parser.add_argument('--table', choices=list(TABLES), default='refunds')
    parser.add_argument('--events', type=int, default=1)
    parser.add_argument('--timeout', type=int, default=120)
    parser.add_argument('--json', action='store_true', help='print every field as JSON instead of the short table')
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
        table = table_arg(args.target or 'refunds')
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
    if args.json:
        print(json.dumps(data, ensure_ascii=False, default=str, indent=2))
    else:
        print('\n'.join(RENDER[args.action](data)))


if __name__ == '__main__':
    main()
