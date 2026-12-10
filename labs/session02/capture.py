"""Session 02 read-only inspections; run inside the runner container through lab.sh.

Connect is read with GET only, and Kafka with a bounded scan that has no consumer group.
No connector change, offset commit, restart or reset.
"""
import argparse
import json
import re
import time

# Explicit allowlist: connection passwords and arbitrary settings are never printed.
SAFE_CONFIG = ('connector.class', 'plugin.name', 'slot.name', 'publication.name',
               'publication.autocreate.mode', 'table.include.list', 'topic.prefix',
               'snapshot.mode', 'tombstones.on.delete', 'key.converter', 'value.converter',
               'key.converter.schemas.enable', 'value.converter.schemas.enable',
               'time.precision.mode', 'heartbeat.interval.ms')


def safe_config(config):
    return {key: config[key] for key in SAFE_CONFIG if key in config}


def connector():
    import requests
    base = 'http://connect:8083/connectors/source-postgres'
    config = requests.get(base + '/config', timeout=10)
    config.raise_for_status()
    status = requests.get(base + '/status', timeout=10)
    status.raise_for_status()
    status = status.json()
    return {'connector_name': 'source-postgres', 'config': safe_config(config.json()),
            'connector_state': status.get('connector', {}).get('state'),
            'tasks': [{'id': task['id'], 'state': task.get('state')} for task in status.get('tasks', [])],
            'scope': 'Allowlisted settings and states only; RUNNING does not prove delivery'}


def matches(raw_key, raw_value, refund_id):
    """True when the key, or a readable envelope, identifies this refund."""
    try:
        key = json.loads(raw_key) if raw_key else None
    except (ValueError, UnicodeError):
        key = None
    if isinstance(key, dict) and key.get('refund_id') == refund_id:
        return True
    try:
        payload = json.loads(raw_value) if raw_value else None
    except (ValueError, UnicodeError):
        return False
    row = (payload.get('after') or payload.get('before')) if isinstance(payload, dict) else None
    return isinstance(row, dict) and row.get('refund_id') == refund_id


def kafka_raw(refund_id):
    from kafka import KafkaConsumer, TopicPartition
    consumer = KafkaConsumer(bootstrap_servers='kafka:9092', group_id=None, enable_auto_commit=False,
                             request_timeout_ms=10000, api_version_auto_timeout_ms=10000)
    try:
        topic = 'cdc.public.refunds'
        partitions = consumer.partitions_for_topic(topic)
        if not partitions:
            raise RuntimeError('Refund topic is absent; inspect connector/topic configuration')
        assigned = [TopicPartition(topic, p) for p in sorted(partitions)]
        consumer.assign(assigned)
        for partition, offset in consumer.beginning_offsets(assigned).items():
            consumer.seek(partition, offset)
        # Read a bounded snapshot without changing Flink's consumer offsets.
        ends = consumer.end_offsets(assigned)
        result, deadline = [], time.monotonic() + 30
        while any(consumer.position(p, timeout_ms=1000) < ends[p] for p in assigned):
            if time.monotonic() > deadline:
                raise TimeoutError('Kafka history scan exceeded 30 seconds')
            for records in consumer.poll(timeout_ms=500, max_records=1000).values():
                for row in records:
                    if row.offset >= ends[TopicPartition(row.topic, row.partition)]:
                        continue
                    if matches(row.key, row.value, refund_id):
                        result.append((row.key, row.value, {'topic': row.topic, 'partition_id': row.partition,
                                                            'kafka_offset': row.offset, 'kafka_ts_ms': row.timestamp}))
        return result
    finally:
        consumer.close()


def parse(namespace):
    from labs.session02.event_parser import parse_event
    refund_id = namespace + '-r1'
    return {'refund_id': refund_id, 'origin': 'live_kafka',
            'parsed_events': [parse_event(key, value, metadata) for key, value, metadata in kafka_raw(refund_id)],
            'scope': 'Bounded retained-log read, no group ID and no offset commit'}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=['connector', 'parse'])
    parser.add_argument('namespace', nargs='?')
    args = parser.parse_args()
    if args.action == 'connector':
        if args.namespace:
            parser.error('connector takes no namespace')
        data = connector()
    else:
        if not args.namespace or not re.fullmatch(r's01-[a-z0-9-]{3,48}', args.namespace):
            parser.error('Use a namespace such as s01-demo-d')
        data = parse(args.namespace)
    print(json.dumps(data, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
