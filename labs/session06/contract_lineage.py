"""Session 06 part 2: dbt model contracts and lineage; run inside the runner container through lab.sh.

contract-break copies the dbt project to a temporary folder inside the container, changes the SQL of
fct_payment in the copy only and runs dbt for that model; the enforced contract stops it before the table is
replaced, and the Iceberg snapshot of lake.silver.fct_payment is read before and after to show that.
contract-ok is its pair: dbt build of fct_payment from the repository's project, which replaces the table with
the same rows and runs its tests. lineage lists the project with dbt ls and changes nothing.
The default output is a short table; --json prints every field.
"""
import argparse
import json
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unicodedata

MODELS = ('dim_order', 'fct_payment', 'fct_refund', 'mart_order_settlement', 'mart_daily_settlement')
TABLE = 'lake.silver.fct_payment'
MODEL_SQL = 'select payment_id, order_id, amount, status'
# Each case changes one line of fct_payment.sql in the copy; the contract in _silver__models.yml stays as it is.
BREAKS = {
    'type': ('select payment_id, order_id, cast(amount as string) amount, status',
             'amount를 문자열로 바꿈 (cast(amount as string) amount)'),
    'rename': ('select payment_id, order_id, amount as amount_krw, status',
               'amount 열 이름을 amount_krw로 바꿈 (amount as amount_krw)'),
}
ANSI = re.compile(r'\x1b\[[0-9;]*m')
STAMP = re.compile(r'^\d\d:\d\d:\d\d\s+')


def spark_cursor():
    from scripts.pipeline import connect
    return connect(wait=True).cursor()


def table_state():
    cursor = spark_cursor()
    cursor.execute(f'SELECT snapshot_id, committed_at FROM {TABLE}.snapshots ORDER BY committed_at DESC LIMIT 1')
    snapshot_id, committed_at = cursor.fetchall()[0]
    cursor.execute(f'SELECT count(*), sum(amount) FROM {TABLE}')
    count, total = cursor.fetchall()[0]
    cursor.execute(f'DESCRIBE TABLE {TABLE}')
    columns = [(r[0], r[1]) for r in cursor.fetchall() if r[0] and not r[0].startswith('#')]
    return {'snapshot_id': snapshot_id, 'committed_at': committed_at, 'rows': count, 'amount_sum': total,
            'columns': columns}


def clean(output):
    return [STAMP.sub('', ANSI.sub('', line)) for line in output.splitlines()]


def dbt(command, project='dbt'):
    run = subprocess.run(['dbt', *command, '--project-dir', project, '--profiles-dir', 'dbt', '--no-use-colors'],
                         capture_output=True, text=True)
    return run.returncode, clean(run.stdout + run.stderr)


def done_line(lines):
    found = [line.strip() for line in lines if line.strip().startswith('Done. PASS=')]
    return found[-1] if found else None


def contract_lines(lines):
    """The contract error and its column table, without the macro call stack."""
    keep, inside = [], False
    for line in lines:
        text = line.strip()
        if 'This model has an enforced contract that failed' in text:
            inside = True
        if inside and text.startswith('> '):
            break
        if text and (inside or text.startswith('[ERROR]: in model') or text.startswith('Compilation Error')):
            keep.append(text)
    return keep


def contract_break(case):
    before = table_state()
    replacement, description = BREAKS[case]
    with tempfile.TemporaryDirectory(prefix='session06-contract-') as folder:
        project = Path(folder) / 'dbt'
        shutil.copytree('dbt', project, ignore=shutil.ignore_patterns('target', 'logs', 'dbt_packages'))
        model = project / 'models' / 'silver' / 'fct_payment.sql'
        text = model.read_text()
        if text.count(MODEL_SQL) != 1:
            raise SystemExit('dbt/models/silver/fct_payment.sql의 select 줄이 예상과 달라요. 저장소 파일을 고쳤다면 '
                             'git diff dbt/로 봐요.')
        model.write_text(text.replace(MODEL_SQL, replacement))
        code, lines = dbt(['run', '--select', 'fct_payment'], str(project))
    after = table_state()
    return {'case': case, 'change': description, 'changed_line': replacement, 'dbt_returncode': code,
            'dbt': done_line(lines), 'contract_error': contract_lines(lines), 'before': before, 'after': after,
            'table_unchanged': before['snapshot_id'] == after['snapshot_id'],
            'output': lines if code == 0 or not contract_lines(lines) else None,
            'scope': 'The change was made in a throwaway copy; the repository dbt folder was not changed.'}


def contract_ok():
    before = table_state()
    code, lines = dbt(['build', '--select', 'fct_payment'])
    after = table_state()
    return {'dbt_returncode': code, 'dbt': done_line(lines),
            'steps': [line.strip() for line in lines if re.match(r'\s*\d+ of \d+ (OK|PASS|FAIL|ERROR|SKIP)', line)],
            'before': before, 'after': after, 'table_replaced': before['snapshot_id'] != after['snapshot_id'],
            'output': lines if code != 0 else None,
            'scope': 'dbt build of fct_payment from the repository project: the same rows, a new snapshot.'}


def short(unique_id):
    # model.cdc_study.dim_order -> dim_order, source.cdc_study.silver.orders -> silver.orders
    kind, _, *rest = unique_id.split('.')
    return '.'.join(rest) if kind == 'source' else rest[-1]


def list_nodes():
    run = subprocess.run(['dbt', 'ls', '--project-dir', 'dbt', '--profiles-dir', 'dbt', '--output', 'json',
                          '--output-keys', 'name', 'resource_type', 'unique_id', 'depends_on', 'config', 'columns'],
                         capture_output=True, text=True)
    if run.returncode != 0:
        raise SystemExit(run.stdout + run.stderr)
    return [json.loads(line) for line in (l.strip() for l in run.stdout.splitlines()) if line.startswith('{')]


def lineage_summary(nodes, model):
    """Upstream levels, downstream levels, the contract and tests of one model, from dbt ls output."""
    by_id = {n['unique_id']: n for n in nodes}
    parents = {n['unique_id']: [p for p in (n.get('depends_on') or {}).get('nodes', []) if p in by_id]
               for n in nodes if n['resource_type'] in ('model', 'source')}
    children = {}
    for child, ps in parents.items():
        for p in ps:
            children.setdefault(p, []).append(child)
    target = next((u for u, n in by_id.items() if n['resource_type'] == 'model' and n['name'] == model), None)
    if target is None:
        raise SystemExit(f'{model} 모델이 dbt 프로젝트에 없어요.')

    def levels(start, edges):
        found, seen, frontier = [], {start}, [start]
        while frontier:
            frontier = sorted({n for f in frontier for n in edges.get(f, []) if n not in seen})
            seen.update(frontier)
            if frontier:
                found.append([label(by_id[n]) for n in frontier])
        return found

    def label(node):
        schema = (node.get('config') or {}).get('schema')
        name = short(node['unique_id'])
        return f'source {name}' if node['resource_type'] == 'source' else (f'{schema}.{name}' if schema else name)

    node = by_id[target]
    config = node.get('config') or {}
    columns = [{'name': c, 'data_type': (v or {}).get('data_type')} for c, v in (node.get('columns') or {}).items()]
    tests = sorted(n['name'] for n in nodes if n['resource_type'] == 'test'
                   and target in (n.get('depends_on') or {}).get('nodes', []))
    return {'model': label(node), 'upstream': levels(target, parents), 'downstream': levels(target, children),
            'contract_enforced': bool((config.get('contract') or {}).get('enforced')),
            'materialized': config.get('materialized'), 'role': (config.get('meta') or {}).get('role'),
            'columns': columns, 'tests': tests,
            'scope': 'dbt ls: table-level lineage from ref() and source(). Nothing was built or tested. '
                     'Column-level lineage and owners live in the catalog (OpenMetadata), not in dbt.'}


def lineage(model):
    return lineage_summary(list_nodes(), model)


def width(text):
    return sum(2 if unicodedata.east_asian_width(c) in 'WF' else 1 for c in text)


def table_lines(headers, body, indent=''):
    cells = [[str(h) for h in headers]] + [['-' if v is None else str(v) for v in r] for r in body]
    widths = [max(width(r[i]) for r in cells) for i in range(len(headers))]
    return [indent + '  '.join(c + ' ' * (w - width(c)) for c, w in zip(r, widths)).rstrip() for r in cells]


def state_rows(data):
    b, a = data['before'], data['after']
    return table_lines(['', 'snapshot_id', 'commit 시각(UTC)', '행 수', 'amount 합', 'amount 타입'],
                       [[name, s['snapshot_id'], str(s['committed_at'])[:19], s['rows'], f"{s['amount_sum']:,}",
                         dict(s['columns']).get('amount', '(없음)')] for name, s in (('실행 전', b), ('실행 뒤', a))],
                       '  ')


def render_contract_break(data):
    lines = [f"계약 깨 보기 ({data['case']}): 임시 복사본의 fct_payment.sql에서 {data['change']}",
             f"  바꾼 줄: {data['changed_line']}",
             '  계약(dbt/models/silver/_silver__models.yml)은 그대로: amount data_type bigint',
             f"dbt run --select fct_payment → {data['dbt'] or '(Done 줄 없음)'}"]
    lines += ['  ' + line for line in data['contract_error']]
    lines.append(f'{TABLE} (SELECT만 했어요):')
    lines += state_rows(data)
    if data['dbt_returncode'] != 0 and data['contract_error'] and data['table_unchanged']:
        lines.append('판정: 예상한 실패예요. 계약 검사에서 멈춰서 테이블을 바꾸지 않았어요(snapshot이 같아요).')
        lines.append('볼 곳: 표의 mismatch_reason 열과, 실행 전·뒤 snapshot_id가 같은 것. 저장소 dbt/는 바꾸지 않았으니 '
                     '되돌릴 것이 없어요. 정상 실행은 ./labs/session06/lab.sh contract-ok')
    else:
        lines.append('판정: 예상과 달라요. 아래 dbt 출력을 봐요.')
        lines += ['  ' + line for line in data['output'] or []]
    return lines


def render_contract_ok(data):
    lines = ['계약 지키기: 저장소 dbt/ 그대로 dbt build --select fct_payment (모델 1개와 그 테스트)']
    lines += ['  ' + s for s in data['steps']]
    lines.append(f"→ {data['dbt'] or '(Done 줄 없음)'}")
    lines.append(f'{TABLE} (SELECT만 했어요):')
    lines += state_rows(data)
    if data['dbt_returncode'] == 0 and data['table_replaced']:
        lines.append('판정: 계약을 통과해 테이블을 새로 만들었어요(새 snapshot). 행 수와 amount 합은 그대로예요.')
    else:
        lines.append('판정: 예상과 달라요. 아래 dbt 출력을 봐요.')
        lines += ['  ' + line for line in data['output'] or []]
    return lines


def render_lineage(data):
    lines = [f"계보 {data['model']} (dbt manifest, 실행하지 않았어요)",
             f"materialized {data['materialized']} · role {data['role']} · 계약 "
             f"{'enforced' if data['contract_enforced'] else '없음'}"]
    lines.append('상류 (이 모델이 읽는 것, 가까운 순):')
    lines += [f'  {i}단계  ' + ', '.join(level) for i, level in enumerate(data['upstream'], 1)] or ['  없음']
    lines.append('하류 (이 모델을 읽는 것, 가까운 순):')
    lines += [f'  {i}단계  ' + ', '.join(level) for i, level in enumerate(data['downstream'], 1)] or ['  없음']
    lines.append('계약 열 (이름 · data_type):')
    lines.append('  ' + ', '.join(f"{c['name']} {c['data_type']}" for c in data['columns']))
    lines.append(f"테스트 {len(data['tests'])}개: " + ', '.join(data['tests']))
    lines.append('오너: dbt에는 적지 않아요. 오너·용어·열 단위 계보는 카탈로그(OpenMetadata)가 정본이에요.')
    lines.append('볼 곳: 하류 목록이 이 모델의 열 모양을 바꾸면 영향받는 곳이에요. 계약은 그 모양을 테이블을 바꾸기 '
                 '전에 지켜요.')
    return lines


RENDER = {'contract-break': render_contract_break, 'contract-ok': render_contract_ok, 'lineage': render_lineage}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action', choices=list(RENDER))
    parser.add_argument('target', nargs='?', help='contract-break: type or rename; lineage: model name')
    parser.add_argument('--json', action='store_true', help='print every field as JSON instead of the short table')
    args = parser.parse_args()
    if args.action == 'contract-break':
        if args.target not in BREAKS:
            parser.error('contract-break 뒤에는 type 또는 rename을 넣어요')
        data = contract_break(args.target)
        ok = data['dbt_returncode'] != 0 and bool(data['contract_error']) and data['table_unchanged']
    elif args.action == 'contract-ok':
        if args.target:
            parser.error('contract-ok 뒤에는 아무것도 붙이지 않아요')
        data = contract_ok()
        ok = data['dbt_returncode'] == 0 and data['table_replaced']
    else:
        if args.target not in MODELS:
            parser.error('모델: ' + ' '.join(MODELS))
        data = lineage(args.target)
        ok = True
    if args.json:
        print(json.dumps(data, ensure_ascii=False, default=str, indent=2))
    else:
        print('\n'.join(RENDER[args.action](data)))
    raise SystemExit(0 if ok else 1)


if __name__ == '__main__':
    main()
