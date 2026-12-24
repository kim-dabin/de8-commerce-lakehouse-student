"""Session 06 part 1: late changes and incremental reprocessing; run inside the runner container through lab.sh.

trace, history, compare, snapshot and wait only SELECT (history reads older snapshots with VERSION AS OF).
diff compares the daily Gold now with an older snapshot. incremental and full-refresh copy the dbt project to a
temporary folder inside the container, add the lab model from labs/session06/models and run dbt for that one
model only. It writes the lab table lake.session06.daily_settlement_incremental and nothing else; the repository's
dbt folder and the common Silver and Gold tables are not changed.
The default output is a short table; --json prints every field.
"""
import argparse
import json
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time
import unicodedata

NAMESPACE = r's06-[a-z0-9-]{3,48}'
BRONZE_KEYS = {'orders': 'order_id', 'payments': 'payment_id', 'refunds': 'refund_id'}
MODELS = Path(__file__).resolve().parent / 'models'
LAB_MODEL = 'daily_settlement_incremental'
LAB_TABLE = f'lake.session06.{LAB_MODEL}'
FULL_TABLE = 'lake.gold.mart_daily_settlement'
DAILY_COLUMNS = ('order_date', 'order_count', 'paid', 'refunded', 'net_paid')
AMOUNTS = ('order_count', 'paid', 'refunded', 'net_paid')


def spark_cursor():
    from scripts.pipeline import connect
    return connect(wait=True).cursor()


def rows(cursor, sql):
    cursor.execute(sql)
    return cursor.fetchall()


def records(cursor, sql, columns):
    return [dict(zip(columns, r)) for r in rows(cursor, sql)]


def wait_sql(namespace, table, suffix):
    pk = BRONZE_KEYS[table]
    return (f"SELECT count(*) FROM lake.bronze.{table} WHERE coalesce(get_json_object(payload,'$.after.{pk}'), "
            f"get_json_object(payload,'$.before.{pk}')) = '{namespace}-{suffix}'")


def order_sql(namespace):
    # NAMESPACE allows no quotes, so the literal is safe for Spark SQL.
    return ("SELECT o.order_id, o.ordered_at, o.order_date, o.status, g.paid, g.refunded, g.net_paid "
            "FROM lake.silver.dim_order o LEFT JOIN lake.gold.mart_order_settlement g ON g.order_id = o.order_id "
            f"WHERE o.order_id = '{namespace}-o1'")


ORDER_COLUMNS = ('order_id', 'ordered_at', 'order_date', 'status', 'paid', 'refunded', 'net_paid')


def payment_sql(namespace):
    return ("SELECT 'payment' kind, payment_id, amount, status, is_deleted FROM lake.silver.payments "
            f"WHERE payment_id = '{namespace}-p1' UNION ALL "
            "SELECT 'refund', refund_id, amount, status, is_deleted FROM lake.silver.refunds "
            f"WHERE payment_id = '{namespace}-p1' ORDER BY kind, payment_id")


def daily_sql(table=FULL_TABLE, version=None, day=None):
    at = f' VERSION AS OF {int(version)}' if version is not None else ''
    where = f" WHERE order_date = DATE'{day}'" if day else ''
    return f"SELECT {', '.join(DAILY_COLUMNS)} FROM {table}{at}{where} ORDER BY order_date"


def snapshots_sql(table=FULL_TABLE, limit=1):
    return (f"SELECT snapshot_id, committed_at FROM {table}.snapshots "
            f"ORDER BY committed_at DESC LIMIT {int(limit)}")


def compare_sql():
    """Every date of the lab incremental table next to the full daily mart; differences first."""
    return f"""SELECT coalesce(i.order_date, f.order_date) AS order_date,
           i.order_count AS inc_order_count, i.paid AS inc_paid, i.refunded AS inc_refunded,
           i.net_paid AS inc_net_paid, i.built_at AS inc_built_at,
           f.order_count AS full_order_count, f.paid AS full_paid, f.refunded AS full_refunded,
           f.net_paid AS full_net_paid,
           CASE WHEN f.order_date IS NULL THEN 'missing_in_full'
                WHEN i.order_date IS NULL THEN 'missing_in_incremental'
                WHEN i.order_count = f.order_count AND i.paid = f.paid AND i.refunded = f.refunded
                     AND i.net_paid = f.net_paid THEN 'same'
                ELSE 'different' END AS result,
           datediff(current_date(), coalesce(i.order_date, f.order_date)) AS days_ago
    FROM {LAB_TABLE} i FULL OUTER JOIN {FULL_TABLE} f ON f.order_date = i.order_date
    ORDER BY result = 'same', order_date"""


COMPARE_COLUMNS = ('order_date', 'inc_order_count', 'inc_paid', 'inc_refunded', 'inc_net_paid', 'inc_built_at',
                   'full_order_count', 'full_paid', 'full_refunded', 'full_net_paid', 'result', 'days_ago')


def order_of(cursor, namespace):
    found = records(cursor, order_sql(namespace), ORDER_COLUMNS)
    if not found:
        raise SystemExit(f"{namespace}-o1이 Silver core(dim_order)에 없어요. 먼저 "
                         f"./labs/session06/lab.sh {namespace} order 로 넣어요.")
    return found[0]


def daily_rows(cursor, version=None, day=None):
    return {str(r['order_date']): r for r in records(cursor, daily_sql(version=version, day=day), DAILY_COLUMNS)}


def latest_snapshot(cursor, table=FULL_TABLE):
    found = rows(cursor, snapshots_sql(table))
    return {'snapshot_id': found[0][0], 'committed_at': found[0][1]} if found else None


def trace(namespace):
    cursor = spark_cursor()
    order = order_of(cursor, namespace)
    day = str(order['order_date'])
    return {'order': order, 'silver_rows': records(cursor, payment_sql(namespace),
                                                   ('kind', 'key', 'amount', 'status', 'is_deleted')),
            'daily': daily_rows(cursor, day=day).get(day), 'snapshot': latest_snapshot(cursor),
            'scope': 'One order and the daily Gold row of its order date. SELECT only.'}


def changed_columns(before, after):
    if before is None or after is None:
        return []
    return [c for c in AMOUNTS if before[c] != after[c]]


def diff(namespace, since):
    """The daily Gold now next to the snapshot taken before the correction (time travel)."""
    cursor = spark_cursor()
    order = order_of(cursor, namespace)
    day = str(order['order_date'])
    known = {r[0]: r[1] for r in rows(cursor, f'SELECT snapshot_id, committed_at FROM {FULL_TABLE}.snapshots')}
    if since not in known:
        raise SystemExit(f'snapshot {since}이 {FULL_TABLE}에 없어요.')
    now = latest_snapshot(cursor)
    before_all, after_all = daily_rows(cursor, version=since), daily_rows(cursor)
    other_days = [d for d in sorted(set(before_all) | set(after_all)) if d != day
                  and (d not in before_all or d not in after_all or changed_columns(before_all[d], after_all[d]))]
    before, after = before_all.get(day), after_all.get(day)
    return {'order': order, 'order_date': day,
            'before_snapshot': {'snapshot_id': since, 'committed_at': known[since]}, 'after_snapshot': now,
            'before': before, 'after': after, 'changed': changed_columns(before, after),
            'other_days_changed': other_days, 'days_compared': len(set(before_all) | set(after_all)),
            'scope': 'Daily Gold of the order date before and after the dbt build. The earlier row is read '
                     'from the older snapshot with VERSION AS OF.'}


def history(namespace, limit):
    """The daily Gold row of the order date in each of the latest snapshots: the numbers reported over time."""
    cursor = spark_cursor()
    order = order_of(cursor, namespace)
    day = str(order['order_date'])
    found = []
    for snapshot_id, committed_at in rows(cursor, snapshots_sql(limit=limit)):
        row = daily_rows(cursor, version=snapshot_id, day=day).get(day)
        found.append({'snapshot_id': snapshot_id, 'committed_at': committed_at, 'row': row})
    return {'order_id': order['order_id'], 'order_date': day, 'snapshots': found[::-1],
            'scope': f'{FULL_TABLE} row of one date in the latest {limit} snapshots (one per dbt build).'}


def compare():
    cursor = spark_cursor()
    try:
        found = records(cursor, compare_sql(), COMPARE_COLUMNS)
    except Exception as error:
        if 'not found' in str(error).lower() or 'TABLE_OR_VIEW_NOT_FOUND' in str(error):
            raise SystemExit(f'{LAB_TABLE}이 아직 없어요. 먼저 ./labs/session06/lab.sh incremental 을 실행해요.')
        raise
    latest = max((r['inc_built_at'] for r in found if r['inc_built_at'] is not None), default=None)
    for r in found:
        r['recomputed_last_run'] = latest is not None and r['inc_built_at'] == latest
    counts = {k: sum(r['result'] == k for r in found)
              for k in ('same', 'different', 'missing_in_incremental', 'missing_in_full')}
    needed = max((r['days_ago'] for r in found if r['result'] != 'same' and r['days_ago'] is not None), default=None)
    return {'dates': len(found), 'by_result': counts, 'rows': found[:40], 'last_built_at': latest,
            'lookback_needed': needed,
            'scope': f'{LAB_TABLE} (incremental merge) next to {FULL_TABLE} (table, rebuilt every dbt build).'}


def window_start(lookback):
    return rows(spark_cursor(), f'SELECT date_sub(current_date(), {int(lookback)})')[0][0]


def dbt_summary(output):
    done = re.findall(r'Done\. PASS=\d+ WARN=\d+ ERROR=\d+ SKIP=\d+', output)
    return done[-1] if done else None


def lab_table_exists(cursor):
    try:
        return any(r[1] == LAB_MODEL for r in rows(cursor, 'SHOW TABLES IN lake.session06'))
    except Exception:
        return False  # the lake.session06 namespace does not exist before the first run


def run_incremental(lookback, full_refresh):
    """dbt run for the lab model from a throwaway copy of the project; writes only the lab table."""
    started = time.monotonic()
    existed = lab_table_exists(spark_cursor())
    with tempfile.TemporaryDirectory(prefix='session06-dbt-') as folder:
        project = Path(folder) / 'dbt'
        shutil.copytree('dbt', project, ignore=shutil.ignore_patterns('target', 'logs', 'dbt_packages'))
        shutil.copytree(MODELS, project / 'models' / 'session06')
        command = ['dbt', 'run', '--project-dir', str(project), '--profiles-dir', 'dbt', '--no-use-colors',
                   '--select', LAB_MODEL, '--vars', json.dumps({'lookback_days': lookback})]
        if full_refresh:
            command.append('--full-refresh')
        run = subprocess.run(command, capture_output=True, text=True)
    output = run.stdout + run.stderr
    if run.returncode != 0:
        raise SystemExit(output + '\n증분 모델 실행이 실패했어요. 위 ERROR 줄을 봐요. '
                         '공통 Gold가 없으면 먼저 ./scripts/lab.sh exec -T runner python scripts/pipeline.py')
    data = compare()
    data['run'] = {'full_refresh': full_refresh, 'first_run': not existed, 'lookback_days': lookback,
                   'window_start': None if full_refresh or not existed else str(window_start(lookback)),
                   'dbt': dbt_summary(output), 'seconds': round(time.monotonic() - started, 1)}
    return data


def snapshot():
    found = latest_snapshot(spark_cursor())
    return {'snapshot_id': found['snapshot_id'] if found else None}


def wait(namespace, table, suffix, events, timeout):
    """Poll until Bronze holds the expected number of events for one key. Read-only."""
    cursor = spark_cursor()
    started = time.monotonic()
    while True:
        found = rows(cursor, wait_sql(namespace, table, suffix))[0][0]
        if found >= events:
            return {'key': f'{namespace}-{suffix}', 'table': f'lake.bronze.{table}', 'events': found,
                    'waited_seconds': round(time.monotonic() - started, 2)}
        if time.monotonic() - started > timeout:
            raise SystemExit(f'{namespace}-{suffix}: {timeout}초 동안 Bronze에 이벤트 {found}/{events}개만 보여요. '
                             '데이터를 다시 넣기 전에 ./labs/session03/lab.sh job 으로 Flink job을 봐요.')
        time.sleep(1.0)


def width(text):
    return sum(2 if unicodedata.east_asian_width(c) in 'WF' else 1 for c in text)


def table_lines(headers, body, indent=''):
    """A plain text table; Korean letters take two columns in a terminal."""
    cells = [[str(h) for h in headers]] + [['-' if v is None else str(v) for v in r] for r in body]
    widths = [max(width(r[i]) for r in cells) for i in range(len(headers))]
    return [indent + '  '.join(c + ' ' * (w - width(c)) for c, w in zip(r, widths)).rstrip() for r in cells]


def won(value):
    return '-' if value is None else f'{value:,}'


def signed(value):
    return '0' if not value else f'{value:+,}'


def amounts(row):
    if not row:
        return '(없음)'
    return f"paid {won(row['paid'])} · refunded {won(row['refunded'])} · net_paid {won(row['net_paid'])}"


def daily_text(row):
    return '(없음)' if not row else f"주문 {row['order_count']}건 · {amounts(row)}"


def render_trace(data):
    o = data['order']
    lines = [f"주문 {o['order_id']} · 주문일 {o['order_date']} (ordered_at {str(o['ordered_at'])[:19]} UTC) "
             '· SELECT만 했어요']
    lines += table_lines(['Silver 현재 상태', '키', '금액', 'status', 'is_deleted'],
                         [['결제' if r['kind'] == 'payment' else '환불', r['key'], won(r['amount']), r['status'],
                           str(r['is_deleted']).lower()] for r in data['silver_rows']], '  ')
    lines.append(f"주문 Gold mart_order_settlement: {amounts(o)}")
    lines.append(f"일별 Gold mart_daily_settlement · {o['order_date']}: {daily_text(data['daily'])}")
    if data['snapshot']:
        lines.append(f"일별 Gold 마지막 snapshot: {data['snapshot']['snapshot_id']} "
                     f"({str(data['snapshot']['committed_at'])[:19]} UTC)")
    lines.append('볼 곳: 일별 줄은 이 주문만이 아니라 같은 날짜 주문의 합이에요. 정정은 이 날짜 줄을 바꿔요.')
    return lines


def render_diff(data):
    o, day, b, a = data['order'], data['order_date'], data['before'], data['after']
    lines = [f"주문 {o['order_id']} (주문일 {day}) · 소급 정정 전후 (SELECT만 했어요)",
             f"비교: 정정 전 snapshot {data['before_snapshot']['snapshot_id']} "
             f"({str(data['before_snapshot']['committed_at'])[:19]} UTC) → 지금 snapshot "
             f"{data['after_snapshot']['snapshot_id']} ({str(data['after_snapshot']['committed_at'])[:19]} UTC)",
             f"일별 Gold {FULL_TABLE} · {day}:"]
    lines += table_lines(['열', '정정 전', '지금', '차이'],
                         [[c, won(b and b[c]), won(a and a[c]),
                           signed((a[c] if a else 0) - (b[c] if b else 0))] for c in AMOUNTS], '  ')
    lines.append(f"주문 Gold mart_order_settlement · {o['order_id']}: {amounts(o)}")
    if data['changed']:
        lines.append(f"바뀐 열 ({day}): " + ', '.join(f"{c} {won(b[c])} → {won(a[c])}" for c in data['changed']))
    else:
        lines.append(f'{day} 줄은 바뀌지 않았어요. 정정이 Bronze·Silver에 들어온 뒤 dbt build가 돌았는지 봐요.')
    others = data['other_days_changed']
    lines.append(f"다른 날짜: {data['days_compared']}일 중 " +
                 ('바뀐 날짜 없음' if not others else '바뀐 날짜 ' + ', '.join(others)))
    lines.append(f'볼 곳: 정정은 오늘 들어왔는데 바뀐 줄은 지난 날짜 {day}예요. 이 날짜 숫자를 이미 보고했다면 '
                 '그 숫자가 바뀐 거예요.')
    return lines


def render_history(data):
    lines = [f"주문 {data['order_id']}의 주문일 {data['order_date']} · 일별 Gold를 dbt 실행(snapshot)마다 "
             '(VERSION AS OF로 SELECT만 했어요)']
    body = []
    for s in data['snapshots']:
        r = s['row']
        body.append([str(s['committed_at'])[:19], s['snapshot_id'], r and r['order_count'], won(r and r['paid']),
                     won(r and r['refunded']), won(r and r['net_paid'])])
    lines += table_lines(['commit 시각(UTC)', 'snapshot_id', 'order_count', 'paid', 'refunded', 'net_paid'],
                         body, '  ')
    lines.append('볼 곳: 위에서 아래로 시간순이에요. 같은 날짜인데 dbt를 돌릴 때마다 숫자가 달라질 수 있어요. '
                 '- 줄은 그때 이 날짜 행이 없었다는 뜻이에요.')
    return lines


RESULTS = {'same': '같음', 'different': '다름', 'missing_in_incremental': '증분에 없음',
           'missing_in_full': '전체에 없음'}


def render_compare(data):
    lines = []
    run = data.get('run')
    if run:
        if run['full_refresh']:
            lines.append(f"전체 재처리(--full-refresh): 증분 테이블을 처음부터 다시 만들었어요 · {run['dbt']} · "
                         f"{run['seconds']}초")
        elif run['first_run']:
            lines.append(f"증분 실행: 테이블이 없어서 처음에는 모든 날짜를 만들었어요 · {run['dbt']} · "
                         f"{run['seconds']}초")
        else:
            lines.append(f"증분 실행: 다시 본 기간 {run['window_start']} 이후 주문일 "
                         f"(lookback_days {run['lookback_days']}) · {run['dbt']} · {run['seconds']}초")
    c = data['by_result']
    lines.append(f'증분 {LAB_TABLE} ↔ 전체 {FULL_TABLE} 날짜별 대조 (SELECT만 했어요)')
    lines.append(f"날짜 {data['dates']}개: 같음 {c['same']} · 다름 {c['different']} · "
                 f"증분에 없음 {c['missing_in_incremental']} · 전체에 없음 {c['missing_in_full']}")
    lines += table_lines(['order_date', '결과', '증분 net_paid', '전체 net_paid', '증분 refunded', '전체 refunded',
                          '마지막 실행에서 다시 계산'],
                         [[r['order_date'], RESULTS.get(r['result'], r['result']), won(r['inc_net_paid']),
                           won(r['full_net_paid']), won(r['inc_refunded']), won(r['full_refunded']),
                           '예' if r['recomputed_last_run'] else '아니요'] for r in data['rows']], '  ')
    if c['different'] or c['missing_in_incremental'] or c['missing_in_full']:
        lines.append('볼 곳: 다름·증분에 없음인 날짜는 증분 테이블이 마지막으로 계산한 뒤 바뀌었는데 다시 계산되지 '
                     '않았어요(다시 볼 기간 밖이거나, 정정 뒤 증분을 아직 안 돌림).')
        lines.append(f"      그 날짜까지 다시 보려면 ./labs/session06/lab.sh incremental --lookback "
                     f"{data['lookback_needed']} 이상, 또는 ./labs/session06/lab.sh full-refresh")
    else:
        lines.append('볼 곳: 모든 날짜가 같음이면 증분 테이블이 전체 계산과 맞아요.')
    return lines


def render_wait(data):
    return [f"{data['table']}에 {data['key']} 이벤트 {data['events']}개 보여요 ({data['waited_seconds']}초 기다림)"]


RENDER = {'trace': render_trace, 'diff': render_diff, 'history': render_history, 'compare': render_compare,
          'incremental': render_compare, 'full-refresh': render_compare, 'wait': render_wait}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['trace', 'diff', 'history', 'compare', 'incremental', 'full-refresh',
                                           'snapshot', 'wait'])
    parser.add_argument('namespace', nargs='?', help='key prefix for trace, diff, history and wait, such as s06-late-1')
    parser.add_argument('--since', type=int, help='snapshot id of the daily Gold before the correction (diff)')
    parser.add_argument('--lookback', type=int, default=3, help='days to recompute in an incremental run')
    parser.add_argument('--limit', type=int, default=10)
    parser.add_argument('--table', choices=list(BRONZE_KEYS), default='refunds')
    parser.add_argument('--suffix', default='r1')
    parser.add_argument('--events', type=int, default=1)
    parser.add_argument('--timeout', type=int, default=120)
    parser.add_argument('--json', action='store_true', help='print every field as JSON instead of the short table')
    args = parser.parse_args()
    keyed = ('trace', 'diff', 'history', 'wait')
    if args.action in keyed:
        if not args.namespace or not re.fullmatch(NAMESPACE, args.namespace):
            parser.error('키 앞부분을 넣어요. 예: s06-late-1')
    elif args.namespace:
        parser.error(f'{args.action}에는 키를 넣지 않아요')
    if args.action == 'diff' and args.since is None:
        parser.error('diff에는 --since <snapshot_id>가 필요해요')
    if not re.fullmatch(r'[opr][1-9]', args.suffix):
        parser.error('--suffix는 o1, p1, r1 같은 모양이에요')
    if not 1 <= args.lookback <= 400:
        parser.error('--lookback은 1에서 400일 사이예요')
    if not 2 <= args.limit <= 20:
        parser.error('--limit은 2에서 20 사이예요')
    if not 1 <= args.events <= 10:
        parser.error('--events는 1에서 10 사이예요')
    if not 10 <= args.timeout <= 300:
        parser.error('--timeout은 10에서 300초 사이예요')
    if args.action == 'trace':
        data = trace(args.namespace)
    elif args.action == 'diff':
        data = diff(args.namespace, args.since)
    elif args.action == 'history':
        data = history(args.namespace, args.limit)
    elif args.action == 'compare':
        data = compare()
    elif args.action in ('incremental', 'full-refresh'):
        data = run_incremental(args.lookback, args.action == 'full-refresh')
    elif args.action == 'snapshot':
        print(snapshot()['snapshot_id'] or '')
        return
    else:
        data = wait(args.namespace, args.table, args.suffix, args.events, args.timeout)
    if args.json:
        print(json.dumps(data, ensure_ascii=False, default=str, indent=2))
    else:
        print('\n'.join(RENDER[args.action](data)))


if __name__ == '__main__':
    main()
