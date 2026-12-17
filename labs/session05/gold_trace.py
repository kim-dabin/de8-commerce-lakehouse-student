"""Session 05 read-only inspections; run inside the runner container through lab.sh.

Silver and Gold are read with Spark SELECT only. The rule action copies the dbt project to a
temporary folder inside the container and runs one extra dbt test there; dbt test only SELECTs.
No DML, dbt run/build, table change or change to the repository's dbt folder.
"""
import argparse
import json
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time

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
    return {'orders': len(found), 'not_same': len(differ), 'rows_not_same': differ[:50],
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
            raise TimeoutError(f'{namespace}-{suffix}: {found} of {events} events in Bronze after {timeout}s; '
                               'check Flink with labs/session03/lab.sh job before changing data again')
        time.sleep(1.0)


def rule():
    """Run one extra singular test against the current Gold from a throwaway copy of the dbt project."""
    with tempfile.TemporaryDirectory(prefix='session05-dbt-') as folder:
        project = Path(folder) / 'dbt'
        shutil.copytree('dbt', project, ignore=shutil.ignore_patterns('target', 'logs', 'dbt_packages'))
        shutil.copy(RULE, project / 'tests' / RULE.name)
        run = subprocess.run(['dbt', 'test', '--project-dir', str(project), '--profiles-dir', 'dbt',
                              '--select', RULE.stem])
    return run.returncode


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['trace', 'check', 'freshness', 'wait', 'rule'])
    parser.add_argument('namespace', nargs='?', help='key prefix for trace and wait, such as s01-demo-d')
    parser.add_argument('--table', choices=list(BRONZE_KEYS), default='refunds')
    parser.add_argument('--suffix', default='r1')
    parser.add_argument('--events', type=int, default=1)
    parser.add_argument('--timeout', type=int, default=120)
    args = parser.parse_args()
    if args.action in ('trace', 'wait'):
        if not args.namespace or not re.fullmatch(NAMESPACE, args.namespace):
            parser.error('Use a key prefix such as s01-demo-d or s05-20261220-110000')
    elif args.namespace:
        parser.error(f'{args.action} takes no key')
    if not re.fullmatch(r'[opr][1-9]', args.suffix):
        parser.error('--suffix is o1, p1, r1, r2 and so on')
    if not 1 <= args.events <= 10:
        parser.error('--events must be between 1 and 10')
    if not 10 <= args.timeout <= 300:
        parser.error('--timeout must be between 10 and 300 seconds')
    if args.action == 'rule':
        raise SystemExit(rule())
    if args.action == 'trace':
        data = trace(args.namespace)
    elif args.action == 'check':
        data = check()
    elif args.action == 'freshness':
        data = freshness()
    else:
        data = wait(args.namespace, args.table, args.suffix, args.events, args.timeout)
    print(json.dumps(data, ensure_ascii=False, default=str, indent=2))


if __name__ == '__main__':
    main()
