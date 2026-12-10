"""Read-only teaching parser for one Debezium record; separate from the running Flink job.

Standard library only. `python3 labs/session02/event_parser.py` reads the synthetic
fixture and needs no Docker, database or Kafka.
"""
import argparse
import json
from pathlib import Path

FIXTURES = Path(__file__).with_name('fixtures') / 'events.jsonl'


def parse_event(raw_key, raw_value, metadata):
    """Interpret one schemaless Debezium record without changing its source metadata.

    Kafka wire null (None) is a tombstone. JSON text 'null' is not a wire null.
    This teaching parser supports row events r/c/u/d, not all Debezium messages.
    """
    result = {'kind': 'invalid', 'metadata': dict(metadata)}

    def invalid(code):
        return {**result, 'error_code': code}

    def decode(raw):
        if not isinstance(raw, (str, bytes, bytearray)):
            raise TypeError('Expected wire bytes, str or None')
        return json.loads(raw)

    try:
        key = decode(raw_key)
    except (ValueError, TypeError, UnicodeError):
        return invalid('invalid_key_json')
    if not isinstance(key, dict) or not key or any(v is None or isinstance(v, (dict, list, bool)) for v in key.values()):
        return invalid('invalid_key_type')
    if raw_value is None:
        return {**result, 'kind': 'tombstone', 'op': None, 'pk': key, 'value_kind': 'wire_null'}
    try:
        value = decode(raw_value)
    except (ValueError, TypeError, UnicodeError):
        return invalid('invalid_value_json')
    if value is None:
        return invalid('invalid_json_null')
    if not isinstance(value, dict):
        return invalid('invalid_envelope_type')
    op = value.get('op')
    if op not in ('r', 'c', 'u', 'd'):
        return invalid('unsupported_op')
    before, after = value.get('before'), value.get('after')
    if any(row is not None and not isinstance(row, dict) for row in (before, after)):
        return invalid('invalid_row_type')
    # DELETE has after=null, so the row and its PK come from before.
    pk_source = 'before' if op == 'd' else 'after'
    row = before if op == 'd' else after
    if not isinstance(row, dict) or any(k not in row or row[k] != v for k, v in key.items()):
        return invalid('missing_or_mismatched_row_key')
    source = value.get('source')
    if source is not None and not isinstance(source, dict):
        return invalid('invalid_source_type')
    source = source or {}
    return {**result, 'kind': 'change', 'op': op, 'pk': {k: row[k] for k in key},
            'pk_source': pk_source, 'before': before, 'after': after, 'row': row,
            'source_lsn': source.get('lsn'), 'source_ts_ms': source.get('ts_ms'),
            'ts_ms': value.get('ts_ms')}


def fixture_results():
    for line in FIXTURES.read_text().splitlines():
        sample = json.loads(line)
        result = parse_event(sample['key'], sample['value'], sample['metadata'])
        yield {'origin': 'synthetic_fixture', 'sample_id': sample['sample_id'], **result}


COLUMNS = (('sample_id', 17), ('kind', 10), ('op', 3), ('pk', 29), ('pk_source', 10),
           ('amount', 7), ('source_lsn', 11), ('error_code', 0))


def summary(result):
    """One fixed-width line per record; --json prints the full result."""
    cells = {'sample_id': result['sample_id'], 'kind': result['kind'], 'op': result.get('op'),
             'pk': json.dumps(result['pk']) if 'pk' in result else None,
             'pk_source': result.get('pk_source'), 'amount': (result.get('row') or {}).get('amount'),
             'source_lsn': result.get('source_lsn'), 'error_code': result.get('error_code')}
    return ' '.join(str('-' if cells[name] is None else cells[name]).ljust(width)
                    for name, width in COLUMNS).rstrip()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--json', action='store_true', help='print the full result, one JSON object per line')
    args = parser.parse_args()
    if not args.json:
        print(' '.join(name.ljust(width) for name, width in COLUMNS).rstrip())
    for result in fixture_results():
        print(json.dumps(result, ensure_ascii=False) if args.json else summary(result))


if __name__ == '__main__':
    main()
