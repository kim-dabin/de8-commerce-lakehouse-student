"""Session 05 read-only inspections; run inside the runner container through lab.sh.

Silver and Gold are read with Spark SELECT only. dag lists the project with dbt ls. The rule action
copies the dbt project to a temporary folder inside the container and runs one extra dbt test there;
dbt test only SELECTs. No DML, dbt run/build, table change or change to the repository's dbt folder.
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

NAMESPACE = r's0[135]-[a-z0-9-]{3,48}'
BRONZE_KEYS = {'orders': 'order_id', 'payments': 'payment_id', 'refunds': 'refund_id'}
RULE = Path(__file__).resolve().parent / 'rules' / 'net_paid_not_negative.sql'
STATE_COLUMNS = {
    'orders': ('order_id', 'status', 'is_deleted'),
    'payments': ('payment_id', 'order_id', 'amount', 'status', 'is_deleted'),
    'refunds': ('refund_id', 'payment_id', 'amount', 'status', 'is_deleted'),
}
GOLD_COLUMNS = ('order_id', 'order_date', 'paid', 'refunded', 'net_paid', 'mart_built_at')
CHECK_COLUMNS = ('order_id', 'expected_paid', 'expected_refunded', 'expected_net_paid',
                 'gold_paid', 'gold_refunded', 'gold_net_paid', 'result', 'mart_built_at')
FRESHNESS_COLUMNS = ('layer', 'table_name', 'last_commit', 'last_data_commit', 'snapshots')


def expected_settlement(payments, refunds):
    """The Gold metric rules applied to Silver current-state rows of one order.

    paid: successful payments that are not deleted.
    refunded: successful refunds that are not deleted and whose payment is a counted payment.
    """
    counted = {p['payment_id']: p for p in payments if not p['is_deleted'] and p['status'] == 'success'}
    paid = sum(p['amount'] for p in counted.values())
    refunded = sum(r['amount'] for r in refunds
                   if not r['is_deleted'] and r['status'] == 'success' and r['payment_id'] in counted)
    return {'paid': paid, 'refunded': refunded, 'net_paid': paid - refunded}


def state_sql(namespace):
    # NAMESPACE allows no quotes, so the literals below are safe for Spark SQL.
    order = f"'{namespace}-o1'"
    payments = f"SELECT payment_id FROM lake.silver.payments WHERE order_id = {order}"
    return {
        'orders': f"SELECT order_id, status, is_deleted FROM lake.silver.orders WHERE order_id = {order}",
        'payments': ("SELECT payment_id, order_id, amount, status, is_deleted FROM lake.silver.payments "
                     f"WHERE order_id = {order} ORDER BY payment_id"),
        'refunds': ("SELECT refund_id, payment_id, amount, status, is_deleted FROM lake.silver.refunds "
                    f"WHERE payment_id IN ({payments}) ORDER BY refund_id"),
    }


def core_sql(namespace):
    order = f"'{namespace}-o1'"
    return {
        'dim_order': f"SELECT order_id, order_date, status FROM lake.silver.dim_order WHERE order_id = {order}",
        'fct_payment': ("SELECT payment_id, order_id, amount, status FROM lake.silver.fct_payment "
                        f"WHERE order_id = {order} ORDER BY payment_id"),
        'fct_refund': ("SELECT refund_id, payment_id, order_id, amount, status, payment_status "
                       f"FROM lake.silver.fct_refund WHERE order_id = {order} ORDER BY refund_id"),
    }


def gold_sql(namespace):
    return (f"SELECT {', '.join(GOLD_COLUMNS)} FROM lake.gold.mart_order_settlement "
            f"WHERE order_id = '{namespace}-o1'")


def check_sql():
    """Every order recomputed from Silver current state next to its Gold row; mismatches first."""
    return """WITH o AS (SELECT order_id FROM lake.silver.orders WHERE NOT is_deleted),
    p AS (SELECT payment_id, order_id, amount FROM lake.silver.payments
          WHERE NOT is_deleted AND status = 'success'),
    paid AS (SELECT order_id, sum(amount) AS paid FROM p GROUP BY order_id),
    refunded AS (SELECT p.order_id, sum(r.amount) AS refunded FROM lake.silver.refunds r
                 JOIN p ON p.payment_id = r.payment_id
                 WHERE NOT r.is_deleted AND r.status = 'success' GROUP BY p.order_id),
    e AS (SELECT o.order_id, coalesce(paid.paid, 0) AS paid, coalesce(refunded.refunded, 0) AS refunded
          FROM o LEFT JOIN paid ON paid.order_id = o.order_id
          LEFT JOIN refunded ON refunded.order_id = o.order_id)
    SELECT coalesce(e.order_id, g.order_id) AS order_id,
           e.paid AS expected_paid, e.refunded AS expected_refunded, e.paid - e.refunded AS expected_net_paid,
           g.paid AS gold_paid, g.refunded AS gold_refunded, g.net_paid AS gold_net_paid,
           CASE WHEN g.order_id IS NULL THEN 'missing_in_gold'
                WHEN e.order_id IS NULL THEN 'missing_in_silver'
                WHEN e.paid = g.paid AND e.refunded = g.refunded AND e.paid - e.refunded = g.net_paid THEN 'same'
                ELSE 'different' END AS result,
           g.mart_built_at AS mart_built_at
    FROM e FULL OUTER JOIN lake.gold.mart_order_settlement g ON g.order_id = e.order_id
    ORDER BY result = 'same', order_id"""


FRESHNESS_TABLES = (('1 Bronze', 'lake.bronze.orders'), ('1 Bronze', 'lake.bronze.payments'),
                    ('1 Bronze', 'lake.bronze.refunds'), ('2 Silver', 'lake.silver.orders'),
                    ('2 Silver', 'lake.silver.payments'), ('2 Silver', 'lake.silver.refunds'),
                    ('3 Silver core', 'lake.silver.dim_order'), ('3 Silver core', 'lake.silver.fct_payment'),
                    ('3 Silver core', 'lake.silver.fct_refund'), ('4 Gold', 'lake.gold.mart_order_settlement'),
                    ('4 Gold', 'lake.gold.mart_daily_settlement'))


def freshness_sql():
    # Bronze keeps empty Flink commits, so last_data_commit counts only commits that added or removed rows.
    data = ("CAST(coalesce(summary['added-records'], '0') AS BIGINT) + "
            "CAST(coalesce(summary['deleted-records'], '0') AS BIGINT) > 0")
    return ' UNION ALL '.join(
        f"SELECT '{layer}' AS layer, '{table}' AS table_name, max(committed_at) AS last_commit, "
        f"max(CASE WHEN {data} THEN committed_at END) AS last_data_commit, count(*) AS snapshots "
        f"FROM {table}.snapshots" for layer, table in FRESHNESS_TABLES) + ' ORDER BY layer, table_name'


def wait_sql(namespace, table, suffix):
    pk = BRONZE_KEYS[table]
    return (f"SELECT count(*) FROM lake.bronze.{table} WHERE coalesce(get_json_object(payload,'$.after.{pk}'), "
            f"get_json_object(payload,'$.before.{pk}')) = '{namespace}-{suffix}'")


def spark_cursor():
    from scripts.pipeline import connect
    return connect(wait=True).cursor()


def rows(cursor, sql):
    cursor.execute(sql)
    return cursor.fetchall()


def records(cursor, sql, columns):
    return [dict(zip(columns, r)) for r in rows(cursor, sql)]


def trace(namespace):
    cursor = spark_cursor()
    state = {t: records(cursor, sql, STATE_COLUMNS[t]) for t, sql in state_sql(namespace).items()}
    core_columns = {'dim_order': ('order_id', 'order_date', 'status'),
                    'fct_payment': ('payment_id', 'order_id', 'amount', 'status'),
                    'fct_refund': ('refund_id', 'payment_id', 'order_id', 'amount', 'status', 'payment_status')}
    core = {t: records(cursor, sql, core_columns[t]) for t, sql in core_sql(namespace).items()}
    gold = records(cursor, gold_sql(namespace), GOLD_COLUMNS)
    order_counted = any(not o['is_deleted'] for o in state['orders'])
    expected = expected_settlement(state['payments'], state['refunds']) if order_counted else None
    actual = gold[0] if gold else None
    if expected is None:
        verdict = 'no counted order in Silver' + ('' if actual is None else '; Gold still has a row')
    elif actual is None:
        verdict = 'Gold has no row yet; run dbt after the Silver refresh'
    elif all(actual[k] == expected[k] for k in expected):
        verdict = 'Gold matches the rules applied to Silver'
    else:
        verdict = 'Gold differs from Silver; Gold was built from an older Silver or the rules changed'
    return {'order_id': f'{namespace}-o1', 'silver_state': state, 'silver_core': core, 'gold': actual,
            'expected_from_silver': expected, 'verdict': verdict,
            'scope': 'One order. Silver state keeps deleted rows (is_deleted); Silver core and Gold drop them.'}


def check():
    found = records(spark_cursor(), check_sql(), CHECK_COLUMNS)
    differ = [r for r in found if r['result'] != 'same']
    counts = {k: sum(r['result'] == k for r in found)
              for k in ('same', 'different', 'missing_in_gold', 'missing_in_silver')}
    return {'orders': len(found), 'not_same': len(differ), 'by_result': counts, 'rows_not_same': differ[:50],
            'scope': 'Gold next to the same rules applied to Silver current state. '
                     'missing_in_gold after a Silver refresh means dbt has not run since.'}


def freshness():
    return {'tables': records(spark_cursor(), freshness_sql(), FRESHNESS_COLUMNS),
            'scope': 'Last Iceberg commit per table. Gold is as new as its last dbt run, not as new as Bronze.'}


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


def rule():
    """Run one extra singular test against the current Gold from a throwaway copy of the dbt project."""
    with tempfile.TemporaryDirectory(prefix='session05-dbt-') as folder:
        project = Path(folder) / 'dbt'
        shutil.copytree('dbt', project, ignore=shutil.ignore_patterns('target', 'logs', 'dbt_packages'))
        shutil.copy(RULE, project / 'tests' / RULE.name)
        run = subprocess.run(['dbt', 'test', '--project-dir', str(project), '--profiles-dir', 'dbt',
                              '--select', RULE.stem])
    print()
    if run.returncode == 0:
        print('규칙 net_paid_not_negative 통과: 순결제액이 음수인 주문이 0건이에요 (위 PASS 줄).')
    else:
        print('규칙 net_paid_not_negative 실패: 위 "FAIL n" 줄의 n이 순결제액이 음수인 주문 수예요.')
        print('볼 곳: 테스트 줄이 FAIL이면 SQL은 돌았고 어긴 행이 나온 것, ERROR이면 SQL이 실행되지 못한 것이에요.')
        print("행 찾기: Explorer '5회차 · 테스트 규칙을 SQL로 · 0행이면 통과' 또는 rules/net_paid_not_negative.sql")
    return run.returncode


def dag():
    """dbt ls as JSON lines, read back into sources, models in run order and tests. Lists only."""
    run = subprocess.run(['dbt', 'ls', '--project-dir', 'dbt', '--profiles-dir', 'dbt', '--output', 'json',
                          '--output-keys', 'name', 'resource_type', 'unique_id', 'depends_on', 'config'],
                         capture_output=True, text=True)
    if run.returncode != 0:
        raise SystemExit(run.stdout + run.stderr)
    nodes = []
    for line in run.stdout.splitlines():
        line = line.strip()
        if line.startswith('{'):
            nodes.append(json.loads(line))
    return dag_summary(nodes)


def dag_summary(nodes):
    def short(unique_id):
        # model.cdc_study.dim_order -> dim_order, source.cdc_study.silver.orders -> silver.orders
        kind, _, *rest = unique_id.split('.')
        return '.'.join(rest) if kind == 'source' else rest[-1]

    by_type = {}
    for n in nodes:
        by_type.setdefault(n['resource_type'], []).append(n)
    models = {n['name']: n for n in by_type.get('model', [])}
    parents = {name: [short(u) for u in (n.get('depends_on') or {}).get('nodes', [])] for name, n in models.items()}
    ordered, seen = [], set()

    def visit(name):
        if name in seen:
            return
        seen.add(name)
        for p in parents[name]:
            if p in models:
                visit(p)
        ordered.append(name)

    for name in sorted(models):
        visit(name)
    return {
        'sources': sorted(short(n['unique_id']) for n in by_type.get('source', [])),
        'models': [{'name': name, 'schema': (models[name].get('config') or {}).get('schema'),
                    'reads': parents[name]} for name in ordered],
        'tests': sorted(({'name': n['name'], 'reads': [short(u) for u in (n.get('depends_on') or {}).get('nodes', [])]}
                         for n in by_type.get('test', [])), key=lambda t: (t['reads'], t['name'])),
        'scope': 'dbt ls: what dbt knows. Nothing was built or tested.',
    }


def width(text):
    return sum(2 if unicodedata.east_asian_width(c) in 'WF' else 1 for c in text)


def table_lines(headers, body, indent=''):
    """A plain text table; Korean letters take two columns in a terminal."""
    cells = [[str(h) for h in headers]] + [['-' if v is None else str(v) for v in r] for r in body]
    widths = [max(width(r[i]) for r in cells) for i in range(len(headers))]
    return [indent + '  '.join(c + ' ' * (w - width(c)) for c, w in zip(r, widths)).rstrip() for r in cells]


def won(value):
    return '-' if value is None else f'{value:,}'


def amounts(row):
    return f"paid {won(row['paid'])} · refunded {won(row['refunded'])} · net_paid {won(row['net_paid'])}"


def flag(value):
    return '-' if value is None else str(value).lower()


VERDICTS = {
    'Gold matches the rules applied to Silver': '같아요. Gold가 지금 Silver와 맞아요.',
    'Gold has no row yet; run dbt after the Silver refresh':
        'Gold에 아직 이 주문이 없어요. Silver 갱신 뒤 dbt build를 실행해야 Gold에 들어와요.',
    'Gold differs from Silver; Gold was built from an older Silver or the rules changed':
        '달라요. Gold가 예전 Silver로 만들어졌거나(dbt 실행 전) 규칙이 바뀌었어요.',
    'no counted order in Silver': 'Silver에 이 주문이 없어요(또는 삭제됨). 키 앞부분이 맞는지 봐요.',
    'no counted order in Silver; Gold still has a row': 'Silver에서는 삭제됐는데 Gold에는 아직 있어요. dbt build 전이에요.',
}


def render_trace(data):
    state, core = data['silver_state'], data['silver_core']
    body = []
    for o in state['orders']:
        body.append(['Silver 현재 상태', '주문', o['order_id'], None, o['status'], flag(o['is_deleted'])])
    for p in state['payments']:
        body.append(['Silver 현재 상태', '결제', p['payment_id'], won(p['amount']), p['status'], flag(p['is_deleted'])])
    for r in state['refunds']:
        body.append(['Silver 현재 상태', '환불', r['refund_id'], won(r['amount']), r['status'], flag(r['is_deleted'])])
    for o in core['dim_order']:
        body.append(['Silver core', 'dim_order', o['order_id'], None, o['status'], f"order_date {o['order_date']}"])
    for p in core['fct_payment']:
        body.append(['Silver core', 'fct_payment', p['payment_id'], won(p['amount']), p['status'], None])
    for r in core['fct_refund']:
        body.append(['Silver core', 'fct_refund', r['refund_id'], won(r['amount']), r['status'], None])
    for name in ('dim_order', 'fct_payment', 'fct_refund'):
        if not core[name]:
            body.append(['Silver core', name, '(없음)', None, None, None])
    lines = [f"주문 {data['order_id']} · Silver 현재 상태 → Silver core → Gold (SELECT만 했어요)"]
    lines += table_lines(['층', '테이블', '키', '금액', 'status', 'is_deleted / 비고'], body)
    expected, gold = data['expected_from_silver'], data['gold']
    lines.append('')
    lines.append('Silver로 다시 계산: ' + (amounts(expected) if expected else '(셀 주문 없음)'))
    lines.append('Gold mart_order_settlement: ' + (amounts(gold) if gold else '(없음)'))
    if gold:
        lines.append(f"Gold를 만든 시각(mart_built_at, UTC): {str(gold['mart_built_at'])[:19]}")
    lines.append('판정: ' + VERDICTS.get(data['verdict'], data['verdict']))
    lines.append('볼 곳: Silver 현재 상태의 is_deleted=true 행은 Silver core에 없어요. Gold 줄과 "다시 계산" 줄의 '
                 'net_paid가 같아야 해요.')
    return lines


RESULTS = {'same': '같음', 'different': '다름', 'missing_in_gold': 'Gold에 없음', 'missing_in_silver': 'Silver에 없음'}


def render_check(data):
    c = data['by_result']
    lines = ['모든 주문의 Gold를 Silver 현재 상태로 다시 계산해 대조했어요 (SELECT만 했어요)',
             f"주문 {data['orders']}건: 같음 {c['same']} · 다름 {c['different']} · "
             f"Gold에 없음 {c['missing_in_gold']} · Silver에 없음 {c['missing_in_silver']}"]
    if data['rows_not_same']:
        lines.append(f"같지 않은 주문 (최대 {len(data['rows_not_same'])}건):")
        lines += table_lines(['order_id', '결과', 'Silver로 계산한 net_paid', 'Gold net_paid'],
                             [[r['order_id'], RESULTS.get(r['result'], r['result']), won(r['expected_net_paid']),
                               won(r['gold_net_paid'])] for r in data['rows_not_same']], '  ')
    lines.append('볼 곳: 같음만 있으면 Gold가 지금 Silver와 맞아요. Gold에 없음은 Silver 갱신 뒤 dbt build를 아직 '
                 '안 돌린 주문이에요.')
    return lines


def render_freshness(data):
    lines = ['층별 마지막 commit 시각 (UTC, 한국 시각 = UTC + 9시간)']
    lines += table_lines(['층', '테이블', '마지막 commit', '데이터가 바뀐 마지막 commit', 'snapshot 수'],
                         [[t['layer'][2:], t['table_name'], str(t['last_commit'])[:19],
                           str(t['last_data_commit'])[:19] if t['last_data_commit'] else None, t['snapshots']]
                          for t in data['tables']])
    lines.append('볼 곳: Gold의 마지막 commit이 Silver보다 이르면 Silver 갱신 뒤 dbt가 아직 돌지 않은 거예요.')
    return lines


def render_wait(data):
    return [f"{data['table']}에 {data['key']} 이벤트 {data['events']}개 보여요 ({data['waited_seconds']}초 기다림)"]


def render_dag(data):
    lines = [f"dbt 프로젝트 dbt/: source {len(data['sources'])}개 · 모델 {len(data['models'])}개 · "
             f"테스트 {len(data['tests'])}개 (목록만, 실행하지 않았어요)",
             'source (dbt 밖에서 만든 입력): ' + ', '.join(data['sources']),
             '모델 (실행 순서, ← 읽는 것):']
    lines += table_lines(['모델', '읽는 것'],
                         [[f"{m['schema']}.{m['name']}" if m['schema'] else m['name'], ', '.join(m['reads'])]
                          for m in data['models']], '  ')
    lines.append('테스트 (← 읽는 모델):')
    lines += table_lines(['테스트', '읽는 것'], [[t['name'], ', '.join(t['reads'])] for t in data['tests']], '  ')
    lines.append('볼 곳: fct_refund가 fct_payment를 읽어서 fct_payment 다음에 실행돼요. 모델 5 + 테스트 15 = '
                 'dbt build의 PASS=20.')
    return lines


RENDER = {'trace': render_trace, 'check': render_check, 'freshness': render_freshness, 'wait': render_wait,
          'dag': render_dag}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['trace', 'check', 'freshness', 'wait', 'rule', 'dag'])
    parser.add_argument('namespace', nargs='?', help='key prefix for trace and wait, such as s01-demo-d')
    parser.add_argument('--table', choices=list(BRONZE_KEYS), default='refunds')
    parser.add_argument('--suffix', default='r1')
    parser.add_argument('--events', type=int, default=1)
    parser.add_argument('--timeout', type=int, default=120)
    parser.add_argument('--json', action='store_true', help='print every field as JSON instead of the short table')
    args = parser.parse_args()
    if args.action in ('trace', 'wait'):
        if not args.namespace or not re.fullmatch(NAMESPACE, args.namespace):
            parser.error('키 앞부분을 넣어요. 예: s01-demo-d, s05-20261220-110000')
    elif args.namespace:
        parser.error(f'{args.action}에는 키를 넣지 않아요')
    if not re.fullmatch(r'[opr][1-9]', args.suffix):
        parser.error('--suffix는 o1, p1, r1, r2 같은 모양이에요')
    if not 1 <= args.events <= 10:
        parser.error('--events는 1에서 10 사이예요')
    if not 10 <= args.timeout <= 300:
        parser.error('--timeout은 10에서 300초 사이예요')
    if args.action == 'rule':
        raise SystemExit(rule())
    if args.action == 'trace':
        data = trace(args.namespace)
    elif args.action == 'check':
        data = check()
    elif args.action == 'freshness':
        data = freshness()
    elif args.action == 'dag':
        data = dag()
    else:
        data = wait(args.namespace, args.table, args.suffix, args.events, args.timeout)
    if args.json:
        print(json.dumps(data, ensure_ascii=False, default=str, indent=2))
    else:
        print('\n'.join(RENDER[args.action](data)))


if __name__ == '__main__':
    main()
