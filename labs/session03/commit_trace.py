"""Session 03 read-only inspections; run inside the runner container through lab.sh.

Flink is read with REST GET only and Iceberg with Spark SELECT only.
No DML, job submission, savepoint, cancel, restart or table change.
"""
import argparse
from datetime import datetime, timezone
import json
import re
import time

FLINK = 'http://jobmanager:8081'
JOB_NAME = 'cdc-bronze'
TABLES = {'orders': ('order_id', '-o1'), 'payments': ('payment_id', '-p1'), 'refunds': ('refund_id', '-r1')}
NAMESPACE = r's0[13]-[a-z0-9-]{3,48}'
CHECKPOINT_KEYS = ('id', 'status', 'trigger_timestamp', 'latest_ack_timestamp', 'end_to_end_duration',
                   'checkpointed_size', 'num_subtasks', 'num_acknowledged_subtasks')
TRACE_COLUMNS = ('bronze_table', 'kafka_offset', 'op', 'source_ts_ms', 'debezium_ts_ms', 'kafka_ts_ms',
                 'ingested_at_ms', 'snapshot_id', 'committed_at_ms', 'checkpoint_id', 'data_file')


def flink_get(path):
    import requests
    response = requests.get(FLINK + path, timeout=10)
    response.raise_for_status()
    return response.json()


def running_job():
    jobs = [j for j in flink_get('/jobs/overview')['jobs'] if j['name'] == JOB_NAME and j['state'] == 'RUNNING']
    if len(jobs) != 1:
        raise RuntimeError(f'Expected one RUNNING {JOB_NAME} job, found {len(jobs)}; nothing was restarted')
    return jobs[0]


def compact_checkpoint(checkpoint):
    return {key: checkpoint.get(key) for key in CHECKPOINT_KEYS if key in checkpoint}


def job():
    found = running_job()
    jid = found['jid']
    config = flink_get(f'/jobs/{jid}/checkpoints/config')
    stats = flink_get(f'/jobs/{jid}/checkpoints')
    latest = (stats.get('latest') or {}).get('completed')
    sinks = sorted({part.split(':')[0].strip() for vertex in flink_get(f'/jobs/{jid}').get('vertices', [])
                    for part in vertex['name'].split('IcebergSink ')[1:]})
    return {'job_name': JOB_NAME, 'job_id': jid, 'state': found['state'],
            'checkpoint_config': {key: config.get(key) for key in ('mode', 'interval', 'timeout', 'min_pause',
                                                                   'max_concurrent', 'externalization')},
            'checkpoint_counts': stats.get('counts'),
            'latest_completed': compact_checkpoint(latest) if latest else None,
            'iceberg_sinks': sinks,
            'scope': 'REST GET only; RUNNING and completed checkpoints do not prove a key is visible in Bronze'}


def checkpoints(limit):
    jid = running_job()['jid']
    history = flink_get(f'/jobs/{jid}/checkpoints').get('history', [])
    return {'job_id': jid, 'history': [compact_checkpoint(c) for c in history[:limit]],
            'scope': 'Flink keeps only recent checkpoint history (default 10); older IDs are not listed'}


def spark_cursor():
    from scripts.pipeline import connect
    return connect(wait=True).cursor()


def rows(cursor, sql):
    cursor.execute(sql)
    return cursor.fetchall()


def commits_sql(table, limit):
    return f"""SELECT snapshot_id, parent_id, committed_at, operation,
        summary['added-records'] AS added_records, summary['added-data-files'] AS added_data_files,
        summary['total-records'] AS total_records, summary['total-data-files'] AS total_data_files,
        summary['flink.max-committed-checkpoint-id'] AS checkpoint_id
        FROM lake.bronze.{table}.snapshots ORDER BY committed_at DESC LIMIT {int(limit)}"""


def commits(table, limit):
    columns = ('snapshot_id', 'parent_id', 'committed_at', 'operation', 'added_records', 'added_data_files',
               'total_records', 'total_data_files', 'checkpoint_id')
    found = rows(spark_cursor(), commits_sql(table, limit))
    return {'table': f'lake.bronze.{table}', 'snapshots': [dict(zip(columns, r)) for r in found],
            'scope': 'Retained snapshots only; one checkpoint is not always one snapshot'}


def key_filter(table, namespace, alias=''):
    pk, suffix = TABLES[table]
    return (f"coalesce(get_json_object({alias}payload,'$.after.{pk}'), "
            f"get_json_object({alias}payload,'$.before.{pk}')) = '{namespace}{suffix}'")


def trace_sql(namespace):
    # NAMESPACE allows no quotes, so the literal below is safe for Spark SQL.
    # _file joins each row to the manifest entry of its data file; the entry keeps the
    # ID of the snapshot that added the file, whose summary keeps the Flink checkpoint ID.
    return ' UNION ALL '.join(f"""SELECT '{table}' AS bronze_table, b.kafka_offset AS kafka_offset,
        get_json_object(b.payload,'$.op') AS op,
        CAST(get_json_object(b.payload,'$.source.ts_ms') AS BIGINT) AS source_ts_ms,
        CAST(get_json_object(b.payload,'$.ts_ms') AS BIGINT) AS debezium_ts_ms,
        unix_millis(b.kafka_ts) AS kafka_ts_ms, unix_millis(b.ingested_at) AS ingested_at_ms,
        e.snapshot_id AS snapshot_id, unix_millis(s.committed_at) AS committed_at_ms,
        CAST(s.summary['flink.max-committed-checkpoint-id'] AS BIGINT) AS checkpoint_id,
        b._file AS data_file
        FROM lake.bronze.{table} b
        LEFT JOIN lake.bronze.{table}.entries e ON e.data_file.file_path = b._file AND e.status < 2
        LEFT JOIN lake.bronze.{table}.snapshots s ON s.snapshot_id = e.snapshot_id
        WHERE {key_filter(table, namespace, 'b.')}""" for table in TABLES) + ' ORDER BY kafka_ts_ms, bronze_table'


def diff(later, earlier):
    return later - earlier if later is not None and earlier is not None else None


def segments(row):
    """Millisecond gaps between the recorded times of one Bronze row; None when a time is missing."""
    return {'source_to_debezium_ms': diff(row['debezium_ts_ms'], row['source_ts_ms']),
            'debezium_to_kafka_ms': diff(row['kafka_ts_ms'], row['debezium_ts_ms']),
            'kafka_to_flink_ms': diff(row['ingested_at_ms'], row['kafka_ts_ms']),
            'flink_to_commit_ms': diff(row['committed_at_ms'], row['ingested_at_ms']),
            'source_to_commit_ms': diff(row['committed_at_ms'], row['source_ts_ms'])}


def iso(ms):
    return datetime.fromtimestamp(ms / 1000, timezone.utc).isoformat(timespec='milliseconds') if ms is not None else None


def match_checkpoint(checkpoint_id, history):
    """The checkpoint whose completion led to the commit, if Flink still lists it."""
    found = [c for c in history if c.get('id') == checkpoint_id]
    if not found:
        return None
    c = found[0]
    return {'id': c['id'], 'status': c.get('status'), 'triggered_at': iso(c.get('trigger_timestamp')),
            'completed_at': iso(c.get('latest_ack_timestamp'))}


def latency(namespace):
    found = [dict(zip(TRACE_COLUMNS, r)) for r in rows(spark_cursor(), trace_sql(namespace))]
    try:
        history = flink_get(f"/jobs/{running_job()['jid']}/checkpoints").get('history', [])
    except Exception as error:
        history, flink_note = [], f'Flink history unavailable: {type(error).__name__}'
    else:
        flink_note = 'Flink history checked'
    events = []
    for row in found:
        events.append({'bronze_table': row['bronze_table'], 'kafka_offset': row['kafka_offset'], 'op': row['op'],
                       'source_committed_at': iso(row['source_ts_ms']), 'debezium_at': iso(row['debezium_ts_ms']),
                       'kafka_ts': iso(row['kafka_ts_ms']), 'ingested_at': iso(row['ingested_at_ms']),
                       'bronze_committed_at': iso(row['committed_at_ms']), 'snapshot_id': row['snapshot_id'],
                       'checkpoint_id': row['checkpoint_id'],
                       'checkpoint': match_checkpoint(row['checkpoint_id'], history),
                       **segments(row), 'data_file': row['data_file']})
    return {'namespace': namespace, 'events': events, 'flink': flink_note,
            'scope': 'Times recorded by PostgreSQL, Debezium, Kafka, Flink and Iceberg on one host clock. '
                     'One observation of these keys, not a service latency target. '
                     'bronze_committed_at is empty when the adding snapshot has expired.'}


def now():
    return datetime.now(timezone.utc)


def wait(namespace, table, timeout, interval):
    """Poll one key's op=c row until a fresh SELECT returns it. Read-only."""
    pk, suffix = TABLES[table]
    sql = (f"SELECT unix_millis(ingested_at) FROM lake.bronze.{table} "
           f"WHERE get_json_object(payload,'$.op') = 'c' AND get_json_object(payload,'$.after.{pk}') = '{namespace}{suffix}'")
    cursor = spark_cursor()
    started, empty_polls = time.monotonic(), []
    while True:
        poll_started = now()
        found = rows(cursor, sql)
        if found:
            ingested_ms = found[0][0]
            after_written = [p for p in empty_polls if ingested_ms is not None and p.timestamp() * 1000 > ingested_ms]
            return {'key': namespace + suffix, 'table': f'lake.bronze.{table}', 'visible': True,
                    'empty_polls': len(empty_polls), 'empty_polls_after_ingested_at': len(after_written),
                    'ingested_at': iso(ingested_ms),
                    'last_empty_poll_at': empty_polls[-1].isoformat(timespec='milliseconds') if empty_polls else None,
                    'visible_poll_at': poll_started.isoformat(timespec='milliseconds'),
                    'waited_seconds': round(time.monotonic() - started, 2),
                    'scope': 'An empty poll after ingested_at means Flink had written the row but no commit made it visible yet'}
        empty_polls.append(poll_started)
        if time.monotonic() - started > timeout:
            raise TimeoutError(f'{namespace}{suffix} not visible in Bronze after {timeout}s; '
                               'check the Flink job and checkpoints before inserting again')
        time.sleep(interval)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['job', 'checkpoints', 'commits', 'latency', 'wait'])
    parser.add_argument('target', nargs='?', help='table for commits; namespace for latency and wait')
    parser.add_argument('--limit', type=int, default=10)
    parser.add_argument('--table', choices=list(TABLES), default='refunds')
    parser.add_argument('--timeout', type=int, default=120)
    args = parser.parse_args()
    if not 1 <= args.limit <= 50:
        parser.error('--limit must be between 1 and 50')
    if not 10 <= args.timeout <= 300:
        parser.error('--timeout must be between 10 and 300 seconds')
    if args.action in ('job', 'checkpoints'):
        if args.target:
            parser.error(f'{args.action} takes no target')
        data = job() if args.action == 'job' else checkpoints(args.limit)
    elif args.action == 'commits':
        table = args.target or 'refunds'
        if table not in TABLES:
            parser.error('Use orders, payments or refunds')
        data = commits(table, args.limit)
    else:
        if not args.target or not re.fullmatch(NAMESPACE, args.target):
            parser.error('Use a namespace such as s01-demo-d or s03-20261213-110000')
        data = latency(args.target) if args.action == 'latency' else wait(args.target, args.table, args.timeout, 1.0)
    print(json.dumps(data, ensure_ascii=False, default=str, indent=2))


if __name__ == '__main__':
    main()
